# Performance History

Compact milestone timeline across dated benchmark runs. Each row links to the run's full detail
folder in [`runs/`](runs/). Current headline bars live in [`README.md`](README.md).

| Date | Revision / Milestone | 20k 1-row commits (`readme_insert`) | 1M scan (`million_rows_scan`) | 20k/100k/1M vector find p95 | 8 GiB open (clean / killed) | Camera 60s turnover 0 ratio | Detail |
|---|---|---|---|---|---|---|---|
| 2026-11-14 | `0c708a97` (baseline suite) | *(see run)* | — | 100k / 1M / 5M baseline | — | — | [`runs/2026-11-14/`](runs/2026-11-14/) |
| 2026-11-26 | `672c1007` (pre-redb-5.0 full suite) | *(see run)* | — | 100k / 1M / 5M / 10M-20M | *(see run)* | *(see run)* | [`runs/2026-11-26/`](runs/2026-11-26/) |
| 2026-12-02 | `eb54776d` (`contextdb-redb` 5.0.0 upgrade) | `29.4 s` (`2.0 MiB`) | — | 100k `1.286 ms` (1p) / `7.776 ms` (all); 1M `29.375 ms` | `6.703 ms` / `3.541 ms` (`v2/numbers.sh`) | `2.09 x` (`10.8 MiB` flat) | [`runs/2026-12-02/`](runs/2026-12-02/) |
| 2026-12-08 | `d00cdaac8` (`refactor/spill-semantic-pass` vs base `74912a689`) | `12.9 s` (base `12.4 s`, `2.0 MiB`) | `475.1 ms` (base `468.2 ms`, `+1.5%`) | 20k `3.224 ms` (base `3.323 ms`, `-3.0%`) | *unmeasured on tip* (`12.741 ms` / `2.765 ms` at `e97a67d3a`, base `13.283 ms` / `3.059 ms`) | `2.09 x` at turnover 0 (matches 2026-12-02, above `2.00 x` bar; `10.8 MiB` flat, `0` refused) | [`runs/2026-12-08/core-numbers.md`](runs/2026-12-08/core-numbers.md) |
| 2026-12-21 | `a885cbef2` (events, sinks, retention, and immutable SQL AST vs `2d5fe530d` / `9f070113b`) | *unmeasured* | *unmeasured* | Cachegrind `-0.74%..+0.45%` vs `2d5fe530d`; `vector_purge 2.15x`, `parent_expiry 2.01x` | *unmeasured* | `44/44` release bars passed (`a_season_stays_level` green) | [`runs/2026-12-21/events-and-retention.md`](runs/2026-12-21/events-and-retention.md) |

Spill baseline (`measure -- spill`, committed SHA `d00cdaac8`, 16 MiB RAM vs unlimited RAM, median
of 3 after 1 warmup): 512 × 64 KiB sort `171.1 ms` (`3.33×`), GROUP BY `177.4 ms` (`2.83×`), shared
`WITH` + `UNION ALL` + `GROUP BY` `308.3 ms` (`3.36×`); 200,000 × 128 B sort `1,904.0 ms` (`4.56×`),
GROUP BY `2,991.3 ms` (`6.62×`). Detail in [`runs/2026-12-08/core-numbers.md`](runs/2026-12-08/core-numbers.md).
