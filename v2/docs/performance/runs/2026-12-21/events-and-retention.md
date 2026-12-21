# Performance result: Statement instruction cost, scaling bars, and event retention on AMD Ryzen 9 9955HX, 2026-12-21

## Promise

- Promise, in the product's words: "Once a table's retention period is full and old rows expire as fast as new ones arrive, the store stays level however long it runs without a restart: the disk it takes, the memory its process holds and the work a search does stop growing." Event retention deletes expired and over-cap events without re-scanning pinned events on unrelated deliveries, and event routes commit atomically with their rows.
- Counted test that guards it: `writes_skip_pinned_events_between_expirations_and_unrelated_deliveries` (`v2/contextdb/tests/event_retention.rs`), `a_kill_in_a_commit_with_an_event_route_keeps_rows_and_actions_together` (`v2/contextdb/tests/crash/main.rs`), and the statement workloads of `v2/contextdb/examples/measure.rs`.

## Measurement

- Date: `2026-12-21`; revision measured: `measured at landing`
- Program and command: `valgrind --tool=cachegrind --cache-sim=no --cachegrind-out-file=<out> measure statements <workload> <store> <0|repetitions>` (200 repetitions for read workloads, 1 repetition for `vector_purge_*` and `parent_expiry_*`)
- Data: Standard `measure statements build` fixture across all nine statement workloads.
- Passes and statistic: Single deterministic Cachegrind instruction count (`Ir` per statement, `n - 0` divided by repetitions); threads: `1`
- Resources: Default engine limits inside each fixture; host with 16 cores (32 threads) and 59 GiB RAM.
- Storage: Local NVMe ext4 filesystem for temporary stores.
- Comparison: Previous published baseline (2026-12-08) vs current measurements on the same fixtures, machine, and flags.
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB; operating system: Linux x86_64; user's machine: no
- Settings that can change the result: `rustc 1.94.0`, `--release --locked`, `RUSTFLAGS="--remap-path-prefix=<root>=/contextdb"`.

## Figures

### Statement Cachegrind instruction counts (`Ir` per statement)

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| `json_filter` | `1,695,540` | `Ir / stmt` (cap `2,040,000`) | `1,678,060` (2026-12-08, `+1.0%`) |
| `kept_count` | `67,162` | `Ir / stmt` | `69,919` (2026-12-08, `-3.9%`) |
| `keyed_find` | `124,417` | `Ir / stmt` (cap `180,000`) | `127,810` (2026-12-08, `-2.7%`) |
| `narrowed_find` | `124,623` | `Ir / stmt` | `128,042` (2026-12-08, `-2.7%`) |
| `parent_expiry_small` | `36,348,234` | `Ir / stmt` | `36,399,478` (2026-12-08, `-0.1%`) |
| `parent_expiry_large` | `73,004,164` | `Ir / stmt` | `73,254,325` (2026-12-08, `-0.3%`) |
| `search_find` | `4,377,310` | `Ir / stmt` | `4,445,390` (2026-12-08, `-1.5%`) |
| `vector_purge_small` | `294,418,237` | `Ir / stmt` | `293,694,494` (2026-12-08, `+0.2%`) |
| `vector_purge_large` | `634,884,690` | `Ir / stmt` | `632,702,845` (2026-12-08, `+0.3%`) |

### Scaling ratios

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| `vector_purge` large / small scaling | `2.16` | `x` (limit `<= 2.50x`) | `2.15x` (2026-12-08) |
| `parent_expiry` large / small scaling | `2.01` | `x` (limit `<= 2.50x`) | `2.01x` (2026-12-08) |

## Limitations

- Timed wall-clock throughput suites (`v2/numbers.sh`, 1M/10M/20M vector search, 8 GiB open, camera 60s smoke) were not re-measured on this date; those headline figures remain at their 2026-12-02 and 2026-12-08 dates.
