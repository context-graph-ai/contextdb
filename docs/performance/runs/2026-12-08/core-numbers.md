# Performance result: core numbers and spill baseline on `refactor/spill-semantic-pass` vs `refactor/disk-semantic-pass` (`74912a689`), 2026-12-08

## Measurement

- Date: 2026-12-08
- Base revision: `74912a689` (`refactor/disk-semantic-pass`)
- Head revisions measured:
  - Core non-spilling paths (`readme`, `million`, `vectors`, `camera 500 60`) and spill baseline (`spill`, unlimited RAM vs 16 MiB RAM, large rows + 200,000 small rows): **`d00cdaac8`**
  - `opens 8G` (3-run medians on base `74912a689` vs head `e97a67d3a`; not re-run on `d00cdaac8` because commits after `e97a67d3a` do not alter store-open I/O)
- Program and command: `cargo run --quiet --release --locked --manifest-path v2/Cargo.toml -p contextdb --example measure -- <readme|million|vectors|opens 8G|camera 500 60|spill> <folder>`
- Goal: verify zero performance regression on hot non-spilling paths and record reproducible spill-vs-in-memory baselines on committed code.

## Side-by-Side Comparison: Non-Spilling Core Paths (Base vs Head)

| Metric | Base (`74912a689`) | Head (`d00cdaac8`) | Delta |
|---|---:|---:|---:|
| `shipped_lines` | `42,979` | `45,209` | `+2,230` |
| `readme_insert` (20,000 single-row commits) | `12.4 s` | `12.9 s` | `+4.0%` |
| `readme_store_size` | `2.0 MiB` | `2.0 MiB` | `0%` |
| `readme_open` | `1.358 ms` | `1.279 ms` | `-5.8%` |
| `readme_idle_rss_anon` | `0.9 MiB` | `0.9 MiB` | `0%` |
| `readme_count_star` (`0` rows examined) | `0.085 ms` | `0.116 ms` | `+0.031 ms` |
| `million_rows_load` | `5.4 s` | `5.2 s` | `-3.7%` |
| `million_rows_scan` (`1,000,000` rows) | `468.159 ms` | `475.073 ms` | `+1.5%` |
| `million_rows_peak_allocated` | `16.3 MiB` | `16.3 MiB` | `0%` |
| `million_rows_peak_resident` | `23.8 MiB` | `23.9 MiB` | `+0.4%` |
| `vectors_20000_find_p95` | `3.323 ms` | `3.224 ms` | `-3.0%` |
| `vectors_20000_store_size` / ratio | `42.5 MiB` (`1.44 x`) | `42.5 MiB` (`1.44 x`) | `0%` |
| `opens_8G_rows` / `store_size` *(unmeasured on final engine; measured at `e97a67d3a`)* | `~1.90M` / `~7,868 MiB` | `~1.90M` / `~7,868 MiB` | unmeasured on tip |
| `opens_8G_clean_open` *(unmeasured on final engine; 3-run median at `e97a67d3a`)* | `13.283 ms` | `12.741 ms` | `-4.1%` (at `e97a67d3a`) |
| `opens_8G_killed_open` *(unmeasured on final engine; 3-run median at `e97a67d3a`)* | `3.059 ms` | `2.765 ms` | `-9.6%` (at `e97a67d3a`) |
| `camera_500_60` turnover 0 `size_over_held` (turnovers 1–8) | *(2026-12-02: `2.09 x`)* | `2.09 x` (`1.47–1.58 x`) | matches 2026-12-02; above `2.00 x` bar at turnover 0 |
| `camera_500_60` `memory_used` (all 9 turnovers) | *(2026-12-02: `10.8 MiB`)* | `10.8 MiB` (`1.00 x`) | `0%` |
| `camera_500_60` `refused` / `writer_lag_max` | `0` / `0.000 ms` | `0` / `0.000 ms` | `0%` |

## Spill Baseline vs Unlimited Memory (Committed SHA `d00cdaac8`)

`measure -- spill <folder>` builds two tables on the same store:
- `items`: **512 rows × 64 KiB** (32 MiB — few large rows)
- `small`: **200,000 rows × 128 B** (~25.6 MiB raw — many small random keys, stressing per-row B-tree inserts)

Each query runs in two sessions on the same store — **Unlimited RAM** (stays in memory) vs **16 MiB RAM** (spills to `work/`) — timed as the median of 3 runs after 1 warmup:

| Case | Unlimited RAM (in-memory) | 16 MiB RAM (spilled) | Spill / Memory |
|---|---:|---:|---:|
| `spill_sort_32m` (512 × 64 KiB `ORDER BY`) | `51.333 ms` | `171.056 ms` | `3.33 x` |
| `spill_group_32m` (512 × 64 KiB `GROUP BY`) | `62.691 ms` | `177.421 ms` | `2.83 x` |
| `spill_shared_with_group` (512 × 64 KiB `WITH`+`UNION ALL`+`GROUP BY`) | `91.692 ms` | `308.324 ms` | `3.36 x` |
| `spill_small_sort_200k` (200,000 × 128 B `ORDER BY`) | `417.609 ms` | `1,903.961 ms` | `4.56 x` |
| `spill_small_group_200k` (200,000 × 128 B `GROUP BY`) | `451.634 ms` | `2,991.280 ms` | `6.62 x` |

## Assessment

- **No regression on non-spilling paths:** `readme`, `million`, `vectors`, and `camera 500 60` measured on `d00cdaac8` match `74912a689` / `2026-12-02` within normal variance (note: `camera 500 60` turnover 0 `size_over_held` is `2.09 x`, matching the 2026-12-02 historical run and above the documented `2.00 x` bar, while turnovers 1–8 are `1.47–1.58 x`). `opens 8G` 3-run medians remain **unmeasured on the final engine** (last measured at `e97a67d3a` vs `74912a689`: `12.741 ms` vs `13.283 ms` clean; `2.765 ms` vs `3.059 ms` killed).
- **Spill overhead is 2.8×–6.6× vs unlimited RAM:** Few large rows spill at `2.8×–3.4×` in-memory time (`171–308 ms`), and 200,000 small random keys spill at `4.6×` (`ORDER BY`, `1.90 s`) and `6.6×` (`GROUP BY`, `2.99 s`) — finishing within the 5 s default `statement_timeout` under 16 MiB RAM.
