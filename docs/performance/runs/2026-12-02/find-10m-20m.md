# Performance result: find at 10,000,000 and 20,000,000 vectors limited to 4 cores and 16 GiB, 2026-12-02

## Promise

- Promise, in the product's words: "The engine's own maintenance does what keeps it there: it rebuilds the index with more clusters as the data grows" (the paragraph "A growing store keeps its search time"); "A growing store keeps its search time". No figure promised for the time or for recall.
- Counted test that guards it: none yet at these sizes.

## Measurement

- Date: 2026-12-02 (00:45 to 07:51 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: for each size N, `cargo run --release --locked --manifest-path v2/Cargo.toml -p contextdb --example measure -- sightings N <folder>`, then `... --example measure -- bound N <folder>/built` (the commands `v2/numbers.sh` runs with `NUMBERS_FIND_LARGE=1`); the store size at rest of 20,000,000 was taken on a copy of the store, opened and given maintenance cycles until the compaction pass had run, which is not a command of the program
- Data: 10,000,000 and 20,000,000 generated sightings of 768 numbers in one partition, loaded, sealed and grouped, then reopened; 100 questions, eighty of stored subjects and twenty of subjects never stored; a bound distance of 0.5 for the `bound` lines
- Passes and statistic: one run of each; p50 and p95 as the lines print them; threads: 1
- Resources: each command limited to 4 cores (cores 4 to 7), 16 GiB of memory with no swap, and a CPU quota of 316 % of one core, which holds the four cores to 4.0 GHz against the host's highest clock of 5,060,976 kHz; engine memory limit 1,073,741,824 bytes in the find sessions
- Storage: ext4 on a local NVMe disk; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory, of which the limits above were given; operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: search mode as named in each row (auto, indexed); the limits above

## Figures

The program prints the bound search with the bound (`with`) and without it (`without`); its `with` lines are the shape the bar is held on. It prints no line for the tight, ties, loose and unbounded shapes, and no recall, hits, max or "past declared" count for a shape.

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| 10000000 sightings, shape bar, mode auto | p50 3.699, p95 46.078; stored right within 200 ms 80/80; never right within 200 ms 20/20; exact rows held 100.0 in 100; refused 0; recall, max and past declared unknown | ms (times in p50, p95) | p50 5.887, p95 56.201; 80/80; 20/20; 100.0; refused 0, 2026-12-01 |
| 10000000 sightings, shape tight, mode auto | unknown (not printed) | ms | unknown |
| 10000000 sightings, shape ties, mode auto | unknown (not printed) | ms | unknown |
| 10000000 sightings, shape loose, mode auto | unknown (not printed) | ms | unknown |
| 10000000 sightings, shape unbounded, mode auto | unknown (not printed) | ms | unknown |
| 10000000 sightings, shape bar, mode indexed | p50 3.396, p95 39.162; stored right within 200 ms 80/80; never right within 200 ms 20/20; exact rows held 100.0 in 100; refused 0; recall, max and past declared unknown | ms (times in p50, p95) | p50 5.666, p95 48.716; 80/80; 20/20; 100.0; refused 0, 2026-12-01 |
| 10000000 sightings, shape tight, mode indexed | unknown (not printed) | ms | unknown |
| 10000000 sightings, shape ties, mode indexed | unknown (not printed) | ms | unknown |
| 10000000 sightings, shape loose, mode indexed | unknown (not printed) | ms | unknown |
| 10000000 sightings, shape unbounded, mode indexed | unknown (not printed) | ms | unknown |
| 20000000 sightings, shape bar, mode auto | p50 59.560, p95 153.964; stored right within 200 ms 80/80; never right within 200 ms 20/20; exact rows held 100.0 in 100; refused 0; recall, max and past declared unknown | ms (times in p50, p95) | p50 53.640, p95 185.833; 80/80; never right 17/20, under the bar of 19; 100.0; refused 0, 2026-12-01 |
| 20000000 sightings, shape tight, mode auto | unknown (not printed) | ms | unknown |
| 20000000 sightings, shape ties, mode auto | unknown (not printed) | ms | unknown |
| 20000000 sightings, shape loose, mode auto | unknown (not printed) | ms | unknown |
| 20000000 sightings, shape unbounded, mode auto | unknown (not printed) | ms | unknown |
| 20000000 sightings, shape bar, mode indexed | p50 59.219, p95 153.948; stored right within 200 ms 80/80; never right within 200 ms 20/20; exact rows held 100.0 in 100; refused 0; recall, max and past declared unknown | ms (times in p50, p95) | p50 52.861, p95 163.885; 80/80; 20/20; 100.0; refused 0, 2026-12-01 |
| 20000000 sightings, shape tight, mode indexed | unknown (not printed) | ms | unknown |
| 20000000 sightings, shape ties, mode indexed | unknown (not printed) | ms | unknown |
| 20000000 sightings, shape loose, mode indexed | unknown (not printed) | ms | unknown |
| 20000000 sightings, shape unbounded, mode indexed | unknown (not printed) | ms | unknown |
| 10000000 sightings, without the bound, auto; indexed: p50 and p95 | 3.615 and 328.697; 3.454 and 292.137 | ms | 6.671 and 341.362; 6.617 and 312.971, 2026-12-01 |
| 20000000 sightings, without the bound, auto; indexed: p50 and p95 | 59.490 and 692.788; 58.830 and 668.555 | ms | 54.112 and 733.302; 54.142 and 719.667, 2026-12-01 |
| 10000000 sightings, ten nearest: exact p50 and p95; indexed p50, p95, recall; automatic p50, p95, recall | 5,611.049 and 5,688.254; 16.289, 1,745.182, 1.0000; 16.378, 1,740.830, 1.0000 | ms | 5,256.434 and 5,353.420; 24.255, 1,658.320, 1.0000; 24.855, 1,653.195, 1.0000, 2026-12-01 |
| 20000000 sightings, ten nearest: exact p50 and p95; indexed p50, p95, recall; automatic p50, p95, recall | 9,387.937 and 9,486.106; 69.416, 2,357.685, 1.0000; 70.764, 2,360.888, 1.0000 | ms | 18,208.533 and 18,284.916; 72.062, 4,881.732, 1.0000; 65.642, 4,877.407, 1.0000, 2026-12-01 |
| 10000000 sightings: load; grouped (cycles) | 470.8; 5,022.8 (15,895 cycles) | s | 492.0; 5,219.2 (16,140 cycles), 2026-12-01 |
| 20000000 sightings: load; grouped (cycles) | 934.4; 9,951.0 (42,678 cycles) | s | 1,035.4; 10,119.9 (43,592 cycles), 2026-12-01 |
| 10000000 sightings: the store; times its data | 52,096.3; 1.77 | MiB | 52,192.0; 1.78, 2026-12-01 |
| 20000000 sightings: the store at rest, after the compaction pass; times its data | 83,583.0 (87,643,131,904 bytes), taken on a copy of the store, opened and given maintenance cycles until the compaction pass had run; 1.42 | MiB | 83,564.0; 1.42, as the program read it, 2026-12-01 |
| open of the reopened store; its anonymous memory; first automatic search | 10,000,000: 0.105 ms, 13.0 MiB, 12.106 ms; 20,000,000: 0.102 ms, 190.3 MiB, 91.471 ms | ms; MiB | 10,000,000: 0.171 ms, 54.0 MiB, 50.238 ms; 20,000,000: 0.174 ms, 160.6 MiB, 88.588 ms, 2026-12-01 |

## Limitations

- The tight, ties, loose and unbounded shapes are not printed by the program, so their recall and times are unknown here.
- `bound` fails when a mode's `with` counts fall under 76 of 80 stored, 19 of 20 never stored or 95 exact rows held in 100; a question counts as right only when answered within 200 ms. Every `bound` command of this revision passed; the parent's 20,000,000 `bound` failed on automatic mode, never right 17 of 20.
- The p95 of the ten-nearest search without a bound is far above its p50 at both sizes (20,000,000 indexed: 2,357.685 against 69.416 ms).
- How the size of the 20,000,000 store depends on when it is read is in [the store-size result](2026-12-02-store-size.md).
- One run of each, under the limits above; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
