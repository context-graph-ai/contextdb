# Performance result: the index regrouped by maintenance, and recall as stores grow, on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "The engine's own maintenance does what keeps it there: it rebuilds the index with more clusters as the data grows ... The host does nothing for it." (the paragraph "A growing store keeps its search time"). No figure promised for recall.
- Counted test that guards it: `the_worker_runs_cycles_until_nothing_is_left` and `a_partition_is_grouped_again_only_when_its_changes_reach_the_declared_share` (`v2/contextdb/tests/vectors_maintenance.rs`) guard automatic maintenance and regrouping. None yet for searches at 10 and 20 million vectors ([their result](2026-12-02-find-10m-20m.md)).

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC; the 10,000,000 and 20,000,000 rows 00:45 to 07:51 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: the `rebuild_20000_*` lines (`measure rebuild 20000 <folder>`), the `*_maintenance*` lines and the recall lines of the find groups of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`; the 10,000,000 and 20,000,000 rows as in [their result](2026-12-02-find-10m-20m.md)
- Data: as named in each row; the `rebuild_20000` column declares `INDEXING_THRESHOLD 10000`; recall is the share of the recorded true ten nearest found, `all_ten` the questions that found all ten, over 100 questions
- Passes and statistic: one run; values as the lines print them; threads: 1; memory limit: 1,073,741,824 bytes in the find sessions
- Resources: no limit on the process, with all 16 cores and 59 GiB of memory available; the 10,000,000 and 20,000,000 rows limited to 4 cores and 16 GiB of memory ([their result](2026-12-02-find-10m-20m.md))
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: search mode as named in each row

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| the `rebuild_20000` store: groups after the first 20,000 vectors and after 20,000 more, moved, with maintenance after each | 141, then 200 | groups | 141, then 200, 2026-12-01 |
| the `rebuild_20000` store: exact, indexed and automatic p95 | 6.892, 3.499 and 3.473; indexed and automatic recall 1.0000 (100 of 100); vectors compared by exact 40,092.2, by indexed and automatic 43,502.7 each on average | ms | 6.759, 3.475 and 3.392; 1.0000; 40,092.2 and 43,502.7, 2026-12-01 |
| maintenance after a load of 100,008 passages: time, cycles, partitions | 10.4 s; 26 cycles; 8 partitions | s | 10.5 s; 26 cycles; 8, 2026-12-01 |
| maintenance after a load of 165,855 passages | 17.7 s; 31 cycles; 8 partitions | s | 17.9 s; 31 cycles; 8, 2026-12-01 |
| maintenance after a load of 1,000,000 sightings | 223.7 s; 1,078 cycles; 1 partition | s | 238.6 s; 1,121 cycles; 1, 2026-12-01 |
| maintenance after a load of 5,000,000 sightings | 1,912.4 s; 7,501 cycles; 1 partition | s | 2,072.8 s; 7,818 cycles; 1, 2026-12-01 |
| indexed recall, 11,588 passages: one, several, all partitions | 1.0000, 1.0000, 1.0000 (100 of 100 each) | recall | the same, 2026-12-01 |
| indexed recall, 100,008 passages: one, several, all | 1.0000, 1.0000, 0.9980 (100, 100, 98 of 100) | recall | the same, 2026-12-01 |
| indexed recall, 165,855 passages: one, several, all | 0.9990, 0.9990, 1.0000 (99, 99, 100 of 100) | recall | the same, 2026-12-01 |
| indexed recall, 1,000,000 sightings and 5,000,000 sightings | 1.0000 (100 of 100) at both | recall | the same, 2026-12-01 |
| 10,000,000 sightings, loose and unbounded shapes, recall | unknown (not printed); the ten-nearest search: 1.0000 (100 of 100), indexed and automatic | recall | unknown; 1.0000, 2026-12-01 |
| 20,000,000 sightings, loose and unbounded shapes, recall | unknown (not printed); the ten-nearest search: 1.0000 (100 of 100), indexed and automatic | recall | unknown; 1.0000, 2026-12-01 |

## Limitations

- Recall is lower than 1.0000 at 100,008 and 165,855 passages in places (0.9980 over all partitions at 100,008; 0.9990 over one or several partitions at 165,855), on both revisions.
- The `rebuild_20000` store is 20,000 generated vectors, then 20,000 more pointing the other way, with maintenance run after each; the second load is what makes maintenance group the partition again, from 141 groups to 200. Half the questions are turned the other way to ask about the second load.
- On that store the indexed and automatic finds compare more vectors on average than exact does (43,502.7 against 40,092.2), and not fewer on 94 of the 100 questions, though they take about half its time. The lines do not say what the extra comparisons are.
- That the engine rebuilt the index with more clusters as the data grew is shown only by the `rebuild_20000` store (141 groups to 200); the other maintenance lines show the cycles and partitions after a load.
- One run; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
