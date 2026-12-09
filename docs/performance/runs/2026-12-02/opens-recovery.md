# Performance result: opens and the open after a kill on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "Crash recovery time after power loss or a kill does not depend on how much the store holds."
- Counted test that guards it: `a_killed_open_reads_the_log_and_last_commit_pages` (`v2/contextdb/tests/crash/main.rs`) kills a writer at 1,000 and at 20,000 rows and holds the pages the next open reads, of a writer and of a read session, to at most 4 more at 20,000 rows. `a_kill_at_any_storage_call_of_a_commit_leaves_all_or_nothing` (same file) guards atomicity.

## Measurement

- Date: 2026-12-02; revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: the open lines of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh` (2026-12-01 23:15 to 2026-12-02 00:43 UTC), and, after it, a separate `cargo run --release --locked --manifest-path v2/Cargo.toml -p contextdb --example measure -- opens 8G <empty folder>` (2026-12-02 00:43 to 00:45 UTC)
- Data: a flat store of about 8 GiB opened clean and opened after its writer was killed, once inside `v2/numbers.sh` (1,904,500 rows, 7,868.0 MiB) and once alone (1,903,500 rows, 7,867.5 MiB); the other stores as named in each row
- Passes and statistic: one run of each; each open time as the line prints it (one open per figure)
- Resources: no limit on the process; all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: whether the opens were of a writer or a read session is not recorded in the lines

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| clean open of the 8 GiB store, alone (`opens_8589934592_clean_open`) | 6.992 (1,903,500 rows, 7,867.5 MiB) | ms | 8.263 (1,907,500 rows, 7,885.0 MiB), 2026-12-01 |
| open after the writer was killed, same store, alone (`opens_8589934592_killed_open`) | 9.403 | ms | 8.693, 2026-12-01 |
| clean open of the 8 GiB store inside `v2/numbers.sh` | 6.703 (1,904,500 rows, 7,868.0 MiB) | ms | 9.031 (1,906,500 rows, 7,884.5 MiB), 2026-12-01 |
| open after the writer was killed, inside `v2/numbers.sh` | 3.541 | ms | 7.916, 2026-12-01 |
| open of 20,000 notes (2.0 MiB) | 1.240 | ms | 1.200, 2026-12-01 |
| open of 10,000 vectors (53.0 MiB); anonymous memory | 0.151 ms; 13.9 MiB | ms; MiB | 0.131 ms; 13.9 MiB (53.2 MiB), 2026-12-01 |
| open of 11,588 passages (51.1 MiB); anonymous memory | 0.102 ms; 11.6 MiB | ms; MiB | 0.086 ms; 11.6 MiB (51.4 MiB), 2026-12-01 |
| open of 100,008 passages (512.3 MiB); anonymous memory | 0.126 ms; 123.5 MiB | ms; MiB | 0.103 ms; 123.4 MiB (514.8 MiB), 2026-12-01 |
| open of 165,855 passages (884.1 MiB); anonymous memory | 0.158 ms; 201.1 MiB | ms; MiB | 0.121 ms; 200.5 MiB (888.5 MiB), 2026-12-01 |
| open of 1,000,000 generated vectors (5,073.3 MiB); anonymous memory | 0.233 ms; 8.1 MiB | ms; MiB | 0.117 ms; 7.6 MiB (5,087.2 MiB), 2026-12-01 |
| open of 1,000,000 sightings (5,072.1 MiB); anonymous memory | 0.139 ms; 5.9 MiB | ms; MiB | 0.123 ms; 6.8 MiB (5,087.2 MiB), 2026-12-01 |
| open of 5,000,000 sightings (26,112.0 MiB); anonymous memory | 0.148 ms; 10.3 MiB | ms; MiB | 0.116 ms; 18.4 MiB (26,112.0 MiB), 2026-12-01 |

## Limitations

- One open each. The two opens of the 8 GiB store after a kill took 9.403 ms and 3.541 ms, and the two clean opens 6.992 ms and 6.703 ms, so the order between a clean open and an open after a kill is not a result.
- The stores differ in kind, so these opens are not a controlled comparison of open time against size. The anonymous memory after open of the passage stores grows with the store (11.6, 123.5 and 201.1 MiB at 11,588, 100,008 and 165,855 passages) where the vector stores stay at 5.9 to 10.3 MiB; the cause was not looked for.
- The open after a kill of the other stores was not timed.
- Time figures are of this machine only; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
