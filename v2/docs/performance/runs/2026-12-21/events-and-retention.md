# Performance result: Statement instruction cost, scaling bars, and event retention on AMD Ryzen 9 9955HX, 2026-12-21

## Promise

- Promise, in the product's words: "Once a table's retention period is full and old rows expire as fast as new ones arrive, the store stays level however long it runs without a restart: the disk it takes, the memory its process holds and the work a search does stop growing." Event retention deletes expired and over-cap events without re-scanning pinned events on unrelated deliveries; statement instruction costs stay within the 2% gate and scaling pairs stay within 2.5x.
- Counted test that guards it: `writes_skip_pinned_events_between_expirations_and_unrelated_deliveries` (`v2/contextdb/tests/event_retention.rs`), `a_kill_in_a_commit_with_an_event_route_keeps_rows_and_actions_together` (`v2/contextdb/tests/crash/main.rs`), and the statement workloads of `v2/contextdb/examples/measure.rs`.

## Measurement

- Date: `2026-12-21`; revision measured: `a885cbef2dbb82ad810811479592679948dd950f`
- Program and command:
  - `valgrind --tool=cachegrind --cache-sim=no --cachegrind-out-file=<out> measure statements <workload> <store> <0|repetitions>` (200 repetitions for read workloads, 1 repetition for `vector_purge_*` and `parent_expiry_*`)
  - `cargo nextest run --manifest-path v2/Cargo.toml --locked --cargo-profile release --profile release` (44 release-profile tests across 10 binaries)
- Data: Standard `measure statements build` fixture; 100,000 sightings, 1,000,000 rows, streaming memory-ceiling, crash-atomicity, and at-the-cap retention fixtures in the release test suite.
- Passes and statistic: Single deterministic Cachegrind instruction count (`Ir` per statement, `n - 0` divided by repetitions); single full release nextest pass (`-j 8`).
- Resources: Default engine limits inside each fixture; host with 16 cores (32 threads) and 59 GiB RAM.
- Storage: Local NVMe ext4 filesystem for the 44 release-profile tests (`TMPDIR` on NVMe); in-memory tmpfs for Cachegrind runs.
- Comparison:
  - Pre-hardening baseline: `2d5fe530d42fc5293c22b43e162edb475b2ef855` vs `a885cbef2dbb82ad810811479592679948dd950f` (same fixtures and flags)
  - Branch base (`dev`): `9f070113b44e1ad68422645104baaa249039eb1d` vs `a885cbef2dbb82ad810811479592679948dd950f` (same fixtures and flags)
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB; operating system: Linux x86_64; user's machine: no
- Settings that can change the result: `rustc 1.94.0`, `--release --locked`, `RUSTFLAGS="--remap-path-prefix=<root>=/contextdb"`.

## Figures

### Statement Cachegrind instruction counts (`Ir` per statement)

| Row | Figure | Unit | Previous (`2d5fe530d`) | Branch base (`9f070113b`) |
|---|---|---|---|---|
| `json_filter` | `1,706,690.4` | `Ir / stmt` (cap `2,040,000`) | `1,699,650.3` (`+0.41%`) | `1,678,415.1` (`+1.68%`) |
| `kept_count` | `70,622.1` | `Ir / stmt` | `71,151.0` (`-0.74%`) | `69,620.9` (`+1.44%`) |
| `keyed_find` | `132,949.3` | `Ir / stmt` (cap `180,000`) | `132,962.0` (`-0.01%`) | `127,817.1` (`+4.02%`) |
| `narrowed_find` | `133,166.1` | `Ir / stmt` | `133,191.1` (`-0.02%`) | `128,073.1` (`+3.98%`) |
| `parent_expiry_small` | `36,438,711.0` | `Ir / stmt` | `36,275,091.0` (`+0.45%`) | `36,391,258.0` (`+0.13%`) |
| `parent_expiry_large` | `73,344,315.0` | `Ir / stmt` | `73,195,347.0` (`+0.20%`) | `73,252,438.0` (`+0.13%`) |
| `search_find` | `4,467,479.2` | `Ir / stmt` | `4,490,663.5` (`-0.52%`) | `4,445,192.5` (`+0.50%`) |
| `vector_purge_small` | `294,489,505.0` | `Ir / stmt` | `293,987,105.0` (`+0.17%`) | `293,670,759.0` (`+0.28%`) |
| `vector_purge_large` | `634,066,962.0` | `Ir / stmt` | `634,052,211.0` (`+0.00%`) | `632,660,432.0` (`+0.22%`) |

### Scaling ratios and release verification

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| `vector_purge` large / small scaling | `2.15` | `x` (limit `<= 2.50x`) | `2.15x` (2026-12-20) |
| `parent_expiry` large / small scaling | `2.01` | `x` (limit `<= 2.50x`) | `2.02x` (2026-12-20) |
| Release-profile test suite | `44 / 44 passed` | tests (`521.97 s`, `-j 8`) | none |
| Debug default nextest + doc + `preserve_order` | `659 + 11 + 87 passed` | tests (`0 failed`) | none |

## Limitations

- Timed wall-clock throughput suites (`v2/numbers.sh`, 1M/10M/20M vector search, 8 GiB open, camera 60s smoke) were not re-run in this pass; those headline figures remain at their 2026-12-02 / 2026-12-08 dates.
- Against branch base `9f070113b`, `keyed_find` (`+4.02%`) and `narrowed_find` (`+3.98%`) exceed the `2.0%` per-PR Cachegrind gate (both deltas were already present at `2d5fe530d`, `+4.03%` and `+4.00%`, and remain well below the `180,000` instruction ceiling). Landing against `dev` requires either recovering ~3k instructions on the keyed-find path or documenting an explicit `cost:` trailer on the landing commit.
