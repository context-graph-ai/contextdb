# Performance result: the consumer's declared find on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "A growing store keeps its search time". No figure promised.
- Counted test that guards it: `a_filtered_search_reads_its_index_range_and_a_ranked_one_asks_every_vector` (`v2/contextdb/tests/vectors_statements.rs`) and the indexed filters of `v2/contextdb/tests/sql/counted_work.sql` count the vectors compared and the rows read. `a_kept_count_is_the_number_of_rows_after_every_kind_of_write_and_reads_no_row` (`v2/contextdb/tests/kept_counts.rs`) counts the rows a kept count reads.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: lines `declared_*`, `kept_count_context_*` and `flip_current_*` of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`
- Data: 100,008 passages loaded through the consumer's own declarations (`declared_100008_*`); the consumer's find statement over one context, several or all; 100 questions
- Passes and statistic: one run; p50 and p95 as the lines print them; threads: 1
- Resources: engine memory limit: 1,073,741,824 bytes in the find sessions (the `_session` lines), threads 1; no limit on the process; all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: build rustflags none; popcount counting; index reader limit 1,073,741,824 bytes; index threads 1; search mode as named in each row

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| one context, p95; rows read, median and p95 | 2.228; 113 and 164 | ms; rows | 2.244; 113 and 164, 2026-12-01 |
| several contexts, p95; rows read, median and p95 | 6.288; 139 and 191 | ms; rows | 5.680; 139 and 191, 2026-12-01 |
| all contexts, p95; rows read, median and p95 | 48.433; 12,702 and 12,749 | ms; rows | 53.485; 12,702 and 12,749, 2026-12-01 |
| the ten nearest the same as exact search's, one, several, all | 100 of 100, 100 of 100, 98 of 100 | questions | 100, 100 and 98 of 100, 2026-12-01 |
| count of a context's rows, p95; rows examined | 0.249; 10,045 | ms; rows | 0.378; 10,045, 2026-12-01 |
| count of a context's rows on a table that keeps the count, p95; rows examined | 0.005; 0 | ms; rows | 0.006; 0, 2026-12-01 |
| a change of 10,045 rows' current flag; bytes written; store before and after three changes | 183.543 ms; 3.6 MiB; 562.4 MiB and 562.4 MiB | ms; MiB | 187.083 ms; 3.6 MiB; 565.9 MiB and 565.9 MiB, 2026-12-01 |
| the store the declarations build | 562.4 MiB; 5,896 bytes a passage; 1.83 times its data | MiB | 565.9 MiB; 5,933 bytes; 1.84 times, 2026-12-01 |
| load | 18.9 | s | 19.0, 2026-12-01 |

## Limitations

- Over all contexts, 98 of 100 questions found the same ten as exact search, on both revisions.
- One run; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
