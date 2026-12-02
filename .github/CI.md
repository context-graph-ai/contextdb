# contextdb CI

The normal gate publishes one source-bound inventory containing 28 unchanged logical PR
command/feature tuples in 25 physical rows and 22 certified integration rows (24 on the
fail-closed certificate fallback). It dispatches the resulting 47 or 49 physical
rows in 54 reviewed execution jobs after `impact` (the count is `job_count` in
`ci-integration-targets.json`). Each job contains at most four slots, each a whole
row or a fragment of one, and attempts every slot even after an earlier failure. Every
failed, cancelled, skipped or missing bundle still fails the validator and stable
`PR checks` aggregate. When integration is classified inactive, the same mapping
retains all 25 physical PR rows and omits only empty integration-only bundles.
Normal mode skips three slow cases that full qualification and nightly keep: the oversized
schema transport journey, `bounded_pull_execution_contract::unrestricted_graph_traversal_obeys_request_budget_beyond_legacy_visited_ceiling`
in the `bounded` binary, and `gate_a_primitives::a3_11_bfs_max_visited_limit` in the `integration`
binary. The mapping is `NORMAL_RELOCATED` in `scripts/ci-integration.py`; both the shard runner and the
integration commands read it, and the faster variants of the same promises run in every gate.

Compile cost is shared. Slots whose crate, features and profile match a shared build
(the engine with `test-seams,iroh`, the engine with the integration features in the test and
release profiles, and the server with and without `test-seams`) do not compile for themselves.
One `test-builds` job per shared build runs `scripts/ci-integration.py build-run`, which builds
the CLI and server and the crate's library, binaries and one small probe test with the exact
feature set, then `scripts/ci-shared-build.sh pack` archives `target/` (receipts and incremental
data excluded) as `build-<crate>~<features>~<profile>-<hash of Cargo.lock and rust-toolchain.toml>`
with one day of retention. Each test job downloads the archive it needs, unpacks it at the same
path and gives every tracked source one fixed old modification time, so Cargo finds the library
units fresh and compiles only the test binaries its slot names. If a download or unpack fails
or the target is not fresh, Cargo simply rebuilds, so results do not depend on the sharing.
A job summary line, `Shared build reuse: N crate compile lines`, records how many crates a job
still compiled (0 means the restored target was fresh). The published `build_matrix` is derived
from the bundle matrix and validated with it.

A row measured to exceed twenty minutes is split into fragments, each a job slot with
a `part` number. A fragment names the cargo targets it runs and, for a target too slow to run
whole, a test slice: `only` lists exact test names, and exactly one slice per target is
`except`, running every test the `only` slices do not name. A test the layout never named
therefore runs once, in the `except` slice. The planner proves that the fragments of a row
place every target exactly once and that the slices of a target are disjoint and complete,
and refuses the plan otherwise. The published matrix names a fragment only by its row and
part (`CI_FRAGMENT`); the runner reads the targets and tests from the reviewed layout and
accepts only a part the layout names for that row. A fragment's receipt
artifact carries a `-part<N>` suffix so fragments of one row never collide.
Three jobs share setup and cache: transactions (default/internal) with relational
storage; vector retrieval (default/internal) with nearest-neighbor index and graph;
and SQL parser with query planning and redb. Each invokes the existing shard runner
sequentially and keeps its stable shard ID and separate receipt directory. Redb
retains `target/redb`; features and profiles are never combined. A failed constituent
is retained while later constituents still run; missing receipts also fail it. Receipt upload includes every
constituent directory, including evidence from a failed bundle. Single-shard local
commands are unchanged. The impact job publishes the source-bound plan and all
54 jobs once; the integration validator checks their disjoint canonical union,
exact inner payloads, and successful bundle matrix result. Each constituent
disables automatic job-ID suffixing and carries the historical `-test` suffix in
its per-row cache key, preserving each old cache namespace; feature sets and
target directories stay unchanged. The cache action uses its baseline behavior for failed jobs.
The compile roots form `lint` → `build`; `features` also needs only `lint`
and runs as a sibling of `build`. Each successor runs after predecessor failure unless the
workflow is cancelled, so the aggregate records every root error. `installed-smoke`,
`lint-macos` and `cross-compile` (which consumes none of `build`'s outputs and has its own
cache) remain independent roots, so the aarch64 build is never queued behind `build`.
Setup savings are a forecast; hosted whole-gate timing remains unproven.

> Normal correctness blocks merge; original scale/corpus qualification
> becomes an explicit full nightly/manual result on its own source SHA. A normal
> green result does not certify that full qualification passed. This changes the
> previous requirement that every affected full case block merge. The thirty-minute
> end-to-end normal gate budget is unproven, including queue and cold setup.

`CI_GATE_MODE=normal` selects the proposed PR route. `CI_GATE_MODE=full` (the
local default) preserves original qualification. PR callers pass normal explicitly;
nightly and manual integration default to full. For local parity:

```sh
CI_GATE_MODE=normal CI_INTEGRATION_DEFAULT=false bash scripts/verify integration
CI_GATE_MODE=full CI_INTEGRATION_DEFAULT=true bash scripts/verify integration
CI_GATE_MODE=normal bash scripts/verify pr
```

Full integration retains all 30 canonical slices, including optional default
commands, release acceptance and the four corpora's 24 cells. Each original schema
root also executes with `test-seams,iroh`, and the oversized authenticated transport
case executes with that feature tuple as well as its original nightly tuple. These
companion commands use unchanged full fixtures and assertions; a failed companion
fails the same full result. Receipts record each exact command. Qualification on a
different SHA supplies no verdict on the PR SHA. Hardware latency qualification
remains the existing dormant/manual path.

The optional production-release route runs the mixed `acceptance` target with
`nightly-tests,test-seams`, because its private observation fixtures require that
feature. The public `acceptance_long_running` and `acceptance_sync` targets keep
`nightly-tests` without `test-seams`; the optional production Cargo-default route
also keeps `nightly-tests`. Each target retains its own command and receipt.

Deferred assertions remain discoverable in their original targets. Every qualification
receipt must report them as ignored rather than executed. The source guard validates
every ignored test by its registered path, case and reason, and rejects missing,
changed, duplicate or unregistered declarations. These checks cover the unshipped vector index route and construction,
received-schema re-upload, fixed-memory legacy replay, owned-host received application,
concurrent staged deletion, allocator paging measurements and inherited storage
assertions. Ignored checks do not establish that their promises are met. Their source
attributes state the concrete reason each remains disabled.

Normal integration has 18 slices after the certified omissions below. It substitutes the 14-case bounded schema root
for the three original full roots and omits only the four full recall corpora.
The sync schema target excludes exactly the module-qualified oversized authenticated
journey using libtest `--skip`; all other 12 cases, including its no-op subprocess
helper, and the separate 50 sync cases remain. The exact skipped name and full
qualification destination are recorded in receipts. A source census fingerprint
fails closed on edits to the sync wrappers/modules until inventory is reviewed.
Calibration, indexed-route correctness (including its known failing assertions),
held-out native scores, declared breadth, search scope, both acceptance profiles,
and every other nightly-feature target stay normal. Only the 59 target closures certified in the manifest omit repeated normal integration
execution (778 identical cases); PR execution remains required. One compile-only
command in the existing library slice builds all 59 under the nightly feature tuple
and `RUSTFLAGS=-D warnings`. Two empty integration slices disappear; full qualification
commands remain unchanged. The optional in-repo certificate records case/ignored lists
and each target's literal source/helper hashes, dependency manifests/configuration and
actual production feature consumers. An unrelated production edit does not invalidate
it. A stale, missing, unknown or inapplicable proof disables dedup: all 59 variants run
in normal integration, with the reason and fallback identities recorded in receipts.
Normal therefore has 18 slices when applicable at planning time and 20 when planning
disables dedup. The plan publishes its exact certificate SHA (or explicit empty decision),
source SHA/fingerprint, mode and default-suite selection in outputs and every matrix row.
The slice receives that row as `CI_INTEGRATION_PLAN`. If a planned certificate becomes
inapplicable or mismatched at runtime, the slice refuses before building and writes a
failure receipt. It does not silently drop coverage or launch a long serial fallback.
A published empty decision always executes all planned targets even if proof later applies.
The normal validator checks the published source/mode/decision and exact mixed matrix, without
recomputing optimization from its own environment. Local CLI execution plans implicitly
once in-process; full remains the default. Contributors can
leave the optimization disabled; lint controls use synthetic fixtures, not live source
recertification. Unresolved/runtime-fixture/lib/bin/extras/schema wrappers, release
coverage and indexed-route failures remain required. Historical eligible repeated test
work is 4,682.51 seconds; the incomplete mapped integration work becomes 6,507.12 seconds
from 11,189.63. These old-source sums exclude compilation, setup, queue, PR work and
new bounded/schema/sync timing; they give no new end-to-end bound or acceptance. Two empty normal schema shard jobs
are removed by consolidating the canonical full targets into the existing bounded
schema shard; the full canonical target union remains checked before routing.
Normal mode rejects `run_default=true`, which would reintroduce full fixtures.


How this repository's continuous integration is organised, what each check
proves, and how to run the same thing locally. The workflow files under
[`workflows/`](workflows/) and the scripts under [`../scripts/`](../scripts/)
are authoritative; this page explains them and must change when they change.
Agents maintaining CI also read [`AGENTS.md`](AGENTS.md).

## Four check, qualification and publication paths, plus development delivery

CI has four check, qualification and publication paths, plus a separate
development-delivery path. They share one local entry point,
[`scripts/verify`](../scripts/verify)
(`bash scripts/verify --help`).

| Path | Workflow | Trigger | What a result means |
|---|---|---|---|
| PR checks | [`ci.yml`](workflows/ci.yml) (`CI`) | push to `dev` or `main`; pull request into `dev` or `main`; manual | Correctness of this exact commit. The aggregate job **`PR checks`** passes only if every PR job succeeded. |
| Extended integration | [`integration.yml`](workflows/integration.yml) (`Extended integration`), called by `ci.yml` and by [`nightly.yml`](workflows/nightly.yml) (`Nightly`, daily 03:00 UTC and manual) | Inside every PR run (gated by the impact classifier), nightly, manual | Nightly-only correctness fixtures (`nightly-tests` feature); the nightly/manual run also repeats the full default workspace and redb suites. |
| Performance measurement | [`performance.yml`](workflows/performance.yml) (`Performance measurement (manual guide)`) | Never — dormant placeholder | **MANUAL TODAY.** The workflow cannot run: its only trigger is a push filter excluding every branch and tag, and manual dispatch is commented out as an owner-only TODO. It never starts or reports a status, checks out nothing and runs no benchmark. Commands are in [`scripts/ci-performance.py`](../scripts/ci-performance.py); bars and publication in [`docs/performance/README.md`](../docs/performance/README.md). |
| Stable publication | [`release.yml`](workflows/release.yml) (`Release`) on a pushed `v*` tag; [`main-image.yml`](workflows/main-image.yml) (`Main Image`) after successful `CI` on a trusted `main` push | Owner-controlled release tag or `main` push | Publishes stable release assets and the `main` container image. Required checks, integration and performance do not publish; CI can start the separate development-delivery path after checks. [`release-dry-run.yml`](workflows/release-dry-run.yml) (manual) rehearses packaging without publishing. The stable release workflow is tag-triggered; no claim that CI currently builds stable binaries. |
| Development delivery | [`build.yml`](workflows/build.yml) (`Build development binaries`), called by `ci.yml` after `PR checks` on a trusted `dev` push; manual dispatch on `dev` with the exact qualified commit | Automatic after the required aggregate succeeds, or manual with a required exact SHA that is current `dev` and has successful same-repository push CI and `PR checks` | Builds Linux x86_64 binaries with read-only build permissions; the publisher alone writes the explicitly unstable `dev-latest` prerelease. This does not satisfy or replace any required check. |

[`flake-hunt.yml`](workflows/flake-hunt.yml) (`Flake Hunt`, Mondays 03:00 UTC and
manual) reruns `cargo test --workspace` up to three times and files or updates a
flaky-test issue. It is diagnostic, not a gate.

## PR checks (`ci.yml`)

Cargo.toml owns the test optimisation and checked-arithmetic settings for local,
PR and integration builds. CI does not override them with
CARGO_PROFILE_TEST_OPT_LEVEL, CARGO_PROFILE_TEST_DEBUG_ASSERTIONS or
CARGO_PROFILE_TEST_OVERFLOW_CHECKS. The manifest-binding test checks manifest
text; external Cargo configuration and environment can still override a local build.

The PR/integration engine-seams shard runs the initial-build/replacement/reclamation journey
once through `scripts/ci-maintenance-journey.sh`, outside the ordinary libtest
invocation. The helper compiles first, then applies a 600-second process limit
with a five-second forced-cleanup grace to that exact case. Both logs and the helper’s exact
exit status (`maintenance.exit`) are retained in the shard receipt. The ordinary invocation skips
only that same case. This CI runner limit detects regressions; hosted duration
is not controlled-hardware performance qualification.

Every job uses `ubuntu-latest`. The shared
environment is all runner cores, no debug info, no incremental builds and an
empty `RUSTFLAGS`; jobs that compile with warnings-as-errors set it per command.
Superseded PR runs are cancelled; push runs are not.

| Check name (as shown on the PR) | Local command | What it proves |
|---|---|---|
| `impact` | `python3 scripts/ci-inventory.py`, then `python3 scripts/ci-impact.py` (CI only) | Two steps in this order. The inventory step runs locally too: every workspace package and the redb fork is covered by a test shard with the right feature closure (fails closed otherwise). The impact step then classifies changed paths for integration (see below); it needs the GitHub Actions event file (`GITHUB_EVENT_PATH`), the `GITHUB_OUTPUT` file and a full-history checkout, so it is not a standalone local command. |
| `lint` | `bash scripts/verify pr lint` | The job installs `ripgrep` before the offline controls. `python3 -B scripts/ci-build-tests.py`, `python3 -B scripts/ci-required-tests.py` and `python3 -B scripts/ci-inventory-tests.py` run in the lint job before `scripts/verify pr lint`: offline delivery, aggregate, target-inventory and timing-receipt regression controls, then `cargo fmt` and `clippy -D warnings` for the workspace **and** the separately-built redb fork. |
| `test / bundle <number> / <behavior families>` — 54 jobs | `CI_CRATE=… CI_SHARD=… CI_FEATURES=… bash scripts/verify pr shard` | The bundles expand to the original 28 logical PR command/feature tuples plus every active integration row. Acceptance runs as separate remaining-module, long-running, and replication targets; vector decoding and delivery, many-context search, and layer search are separate work units. Their physical rows reuse the original logical parent's cache key and preserve its profile and feature closure. The normal plan has 47 physical rows when the source-bound dedup certificate applies and 49 in the conservative fallback. Engine unit builds and `test-seams` builds use one test thread because their proof observers and counters are process-wide; other default builds use parallel libtest execution. The engine's `test-seams,iroh` coverage is partitioned into sixteen physical rows by [`ci-shard-targets.txt`](../scripts/ci-shard-targets.txt). The inventory guard rejects missing or repeated targets and changed parent bindings. The lib shard alone covers examples and doctests within the split group. The redb fork retains its own target directory. |
| `build` | `bash scripts/verify pr build` | Release build of the workspace, then [`verify-packaged-engine.sh`](../scripts/verify-packaged-engine.sh) builds the engine only from packaged crate archives. |
| `features` | `bash scripts/verify pr features` | Supported standalone feature shapes: engine default, engine `mdns`, server `mdns,production-smoke-driver`, plus `cargo doc` for the workspace. |
| `lint-macos` | `bash scripts/verify pr lint` on `macos-latest` | The same `cargo fmt` and `clippy -D warnings` lint entry as `lint`, run natively on macOS in parallel so macOS-only build and lint breaks fail the PR. |
| `installed-smoke` | `bash scripts/verify pr installed` | Installs release CLI and server binaries into a temporary root and runs [`installed-release-durable-sync-smoke.sh`](../scripts/installed-release-durable-sync-smoke.sh), the installed-binary durability and sync smoke over real files and ticketed Iroh. |
| `cross-compile (<target>)` | `CI_TARGET=<target> bash scripts/verify pr cross` | Release build of CLI and server for `aarch64-unknown-linux-gnu`. The macOS targets are set aside until the engine replaces its Linux-only `pipe2`/`SOCK_CLOEXEC` usage with platform implementations. |
| `integration / engine / test-profile / acceptance` and named families | see Extended integration | Nightly-only fixtures when the change affects runtime or integration paths; otherwise the job still runs and records why it was not required. |
| **`PR checks`** | — | Stable aggregate. [`ci-required.py`](../scripts/ci-required.py) fails unless every job above reports `success`, and validates the exact inventory plus the sole development-delivery exception. |

The PR shard list lives only in `scripts/ci-integration-targets.json`; `ci.yml` and
`scripts/verify pr` share that canonical inventory. `bash scripts/verify pr` with no stage runs every stage and every
shard sequentially (cross only when `CI_TARGET` is set).

Normal jobs skip hosted SDK/Docker cleanup only when root free space is a valid
measurement of at least the configured 85,899,345,920 bytes. Lower or invalid
measurements and invalid configuration retain the original cleanup commands and
failure behavior. Full qualification always cleans. The helper prints before/after
free bytes and the skip or fallback reason. This is a reversible runner-resource
hint, not an engine threshold or proof of peak disk demand.

A known source defect is recorded in [`ci-test-shard.sh`](../scripts/ci-test-shard.sh):
two engine integration tests do not compile without test seams, so the default
engine shard runs lib/bin targets only and all engine integration tests run in
the `test-seams,iroh` shard. The production-layout nightly run keeps exposing it.

Each shard also uploads `<shard>.targets.json`: Cargo’s `Running` source label (for example `tests/vector_lazy.rs` or
`unittests src/lib.rs`), or the crate name for doctests, plus the executable,
passed/failed/ignored/measured/filtered counts and Cargo-reported test duration for
every completed libtest binary and doctest target. Missing summaries (for example
a compile failure or interruption) have no fabricated duration; raw logs and the
shard exit status remain authoritative. Receipt tooling errors fail the shard;
ordinary test duration does not. Child-process summaries do not replace
the enclosing binary's final summary. Example compilation has no test duration.
The thirty-minute normal correctness budget applies end to end and remains unverified. This partition is provisional pending isolated-target and full hosted
calibration; one existing schema-replay module exceeded 25 minutes in the baseline.
There is no matrix parallelism cap. Organisation runner availability and queued
job time must be checked during hosted calibration; adding jobs does not create
runner capacity.

### Impact classification

[`ci-impact.py`](../scripts/ci-impact.py) diffs the PR base (or the previous push)
against `HEAD` and classifies each path. It only decides whether the *extra*
nightly fixtures run on a PR; it never removes an original PR check.

Rules apply in this order; the first match wins.

- Known benchmark fixtures (the declared bench sources) and the performance
  metadata files `.github/workflows/performance.yml` and
  `scripts/ci-performance.py` → performance only. These match before the
  `scripts/` and `.github/workflows/` rule below.
- A short allowlist of maintainer files (`.gitignore`, `.dockerignore`, the
  `MAINTENANCE.md` note of the vendored redb crate) → maintainer
  metadata, which needs neither integration nor performance measurement.
- Markdown under `docs/` or `skills/`, top-level Markdown, `LICENSE`, `NOTICE`
  → documentation only.
- Any other path under `crates/`, `tests/`, `scripts/`, `.github/workflows/`,
  and `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `Dockerfile`,
  `docker-compose.yml`, `book.toml` → integration required.
- Anything else, a malformed path, or an empty or unreadable diff (for example a
  first commit with no parent) → unknown, which fails closed to integration
  required.

The job summary prints the reason, the per-path classes and a performance
label: **measurement pending** or **not affected**. Neither is a qualification
or a required gate. The step output `performance_qualification` keeps its
compatibility values `pending-controlled-native-qualification` and
`unaffected`, which `integration.yml` receives and renders with the same two
labels in its skip line. The classifier reads GitHub's event and output files,
so it runs only in CI.

## Extended integration (`integration.yml`)

Local: `bash scripts/verify integration` runs every active slice, continuing other
families after a failing slice and returning failure if any failed.
`CI_INTEGRATION_DEFAULT=false bash scripts/verify integration` matches the PR
call. Select exactly one slice with `bash scripts/verify integration <slice-id>`;
`python3 -B scripts/ci-integration.py check` prints the active ID/name matrix.
Unknown IDs, malformed modes and inactive optional slices fail before Cargo.

[`ci-integration-targets.json`](../scripts/ci-integration-targets.json) declares
the partition. Its test-profile target union is independently compared with the
engine Cargo manifest under `nightly-tests,test-seams,iroh`, including targets
that require nightly features. Omissions and duplicates fail. The same command
selector runs locally and in the reusable workflow. Every slice builds the CLI
and server from this checkout, preserves `RUSTFLAGS=-D warnings` and the original
CLI binary environment, then runs its own Cargo command.

The canonical full manifest preserves 30 logical slices as 36 physical slices, including
four optional default-suite slices; the normal routing view selects 22 physical slices
when the source-bound dedup certificate applies and 26 in its conservative fallback.
Fourteen registered engine targets also run in these existing families and shards;
no qualification job is added. The partition-key and partition-insert tests use
family/shard 8; float equality and the two planner targets use family/shard 2;
in-transaction count and the two native allocator targets use family/shard 1.
Tied index probes, cycle cost and reclaim use family 4 and PR shard 5.
`seed_commit_memory` runs only in full/nightly family 3 with `test-seams` and
`nightly-tests`, preserving its 100,000-row, 768-dimension workload.

The `custody` and `vector` aggregate binaries use family/shard 12. Each runs in
its own Cargo command with one test thread. Shared module prefixes are skipped
only in the aggregate; their existing standalone owners still execute them.
The reviewed `ci-aggregate-routing.json` certificate binds module names, source
closures, wrapper features, cfg guards and allocator semantics. Source drift,
missing or duplicated unique modules, changed owners and changed skip filters
fail closed. The normal and full feature tuples are checked separately. The
full-feature compile/list inventory contains 60 custody and 475 vector cases.
The aggregate filters select one custody case and 94 vector cases, including
eight existing ignored vector cases. Together with the 38 standalone cases,
full qualification selects 133 listed cases. The PR feature tuple selects zero
custody cases, 93 vector cases (eight ignored) and 35 standalone cases; the seed
is absent. Every compiled name was checked against libtest's substring skip
semantics, with no missing unique case or shared case left in the aggregate.
These compile/list results do not establish runtime passes.

**Indexed-search work and latency** and **held-out vector recall and native-score
reference** retain their separate targets. All required engine slices preserve
`nightly-tests,test-seams,iroh`, the test profile and one test thread. Native
compilation and hosted duration calibration of the corpus partition remain
pending; this wiring does not establish a measured speedup or a 30-minute result.

Normal sync has two separate jobs in both PR and extended coverage: **replication,
receipts and policy** (`sync`, 50 existing cases) and **schema replication and atomic publish** (`sync_schema_transactions`, 12 of 13 existing Unix
cases; the exact oversized journey is accounted for in full qualification). The schema parent and nested transport module retain their test namespaces
and exact child-process filters. Both targets require `test-seams`; features,
profiles, assertions, ignored states and thread settings are unchanged. The target
union and dedicated-job guards reject missing, repeated or combined sync families.
Native compile/list verification and hosted timing calibration remain pending.

Full schema replay has three separate qualification jobs; normal PR and integration
use the single bounded target:
**schema replay contracts**, **schema replay / work limited to affected tables**, and
**schema replay / identical schema avoids rebuilding data**. The full cases retain
their assertions and canonical shared helpers. The existing **schema replay
contracts** job also requires `custody_schema_replay_bounded_contract` (16 cases: 15 canonical oracles at a one-row unrelated fixture plus one unique
receipt/contact replication twin) in both PR and extended coverage; no job is added. The proposed normal mode selects only the bounded root; full mode retains all original roots. Compile/list checks do not establish gate timing.
The hard thirty-minute end-to-end correctness budget remains unmet; full-scale qualification relocation requires owner policy approval; hosted acceptance remains pending.

The visible acceptance jobs name **acceptance remaining modules**, **acceptance
long-running sync scale**, and **acceptance replication and convergence** under
both the test and release profiles. `test-profile` means Cargo's debug-like test
profile; the three release-profile jobs partition the existing optimized acceptance rerun. Other jobs name the actual packed
behavior families (sync, reads, schema replay, vector serving and others), with
separate examples compilation and doctests. Required engine commands keep
`nightly-tests,test-seams,iroh` and one test thread. The PR jobs also use readable
family names; internal shard IDs and feature switches remain in receipts.

With `CI_INTEGRATION_DEFAULT=true` (nightly/manual), four additional visible jobs
preserve the original workspace, standalone redb, production-layout nightly and
production-layout release acceptance commands. These keep Cargo's default target
selection, feature unification, custom harnesses, doctests and inherited test
thread mode; they are not narrowed to explicit libtest targets. Redb keeps its
separate target directory. The known standalone production compile defect is
still exposed rather than skipped.

The workflow uses `fail-fast: false` without a concurrency cap. Its always-run
result job checks the validated plan/mode and requires success of the complete
active matrix. Failure, cancellation, a missing plan or an unexpected skip fails
the reusable workflow and therefore the unchanged **PR checks** aggregate.
Inactive integration emits the classified impact reason in logs and summary;
only that explicit inactive mode admits the matrix's expected skip. The original
PR checks still run. Normal PR lint/lint-macos/test/build/features/installed-smoke/cross jobs have 30-minute runaway
caps; helper jobs keep five minutes. Integration slices use 30 minutes in normal mode
and the existing 330 minutes in full qualification. These per-job caps do not bound the
whole normal DAG, setup or queue; they do not establish end-to-end acceptance. The hard thirty-minute normal end-to-end
correctness budget requires cold hosted calibration; per-job timings cannot certify it.

Each slice uploads `extended-integration-<slice>-<run>-<attempt>`, containing raw
build/test logs, `receipt.json` and a summary table. Local artifacts are under
`target/ci-integration-out/run-*/<slice>/` (override the output root with
`CI_INTEGRATION_OUT`). Fresh invocation directories prevent stale evidence.
Receipts identify the source/dirty diff and untracked source hashes, manifest,
fixture hashes, toolchain, features, profile, targets, thread mode and exact
commands. Completed libtest target summaries supply actual declared/runnable
counts, ignores and Cargo-reported duration through the shared shard parser.
Declared counts include filtered/ignored declarations; runnable counts are the
actually passed/failed cases. Incomplete and custom-harness counts stay unknown;
example compilation has no executed test count. No historical case total is
hardcoded or certified by the static target-union proof.

`cargo_command_seconds` includes compilation plus execution of that command;
`binary_build_seconds` records the prerequisite build. `runner_elapsed_seconds`
starts inside the local runner and excludes hosted checkout, toolchain/cache
setup and artifact upload. None is full hosted elapsed or queue time. The hosted
fields remain null/pending until terminal Actions job metadata is collected.
After the run completes, retain the paginated raw metadata with:

```sh
gh api --paginate "repos/<owner>/<repo>/actions/runs/<run-id>/attempts/<attempt>/jobs?per_page=100" > jobs.json
gh api "repos/<owner>/<repo>/actions/runs/<run-id>/attempts/<attempt>" > run.json
```

Match by exact visible job name, run ID and attempt from the receipt. Compute
whole-job elapsed from the job's `completed_at - started_at`, including setup
and upload. Keep raw timestamps and conclusions. The jobs API has no per-job
queued-at timestamp: `started_at - run_started_at` is only a run-relative start
delay (it includes dependencies), not queue duration. Leave queue time unknown
unless an actual per-job queued event is available. Never substitute a shell
step timer or run-relative delay for those missing measurements.

## Performance measurement (`performance.yml`)

**Manual today.** The commands and profiles are in
[`scripts/ci-performance.py`](../scripts/ci-performance.py); the acceptance bars
and the publishing rules are in
[`docs/performance/README.md`](../docs/performance/README.md). `performance.yml` is a dormant placeholder that cannot run today: its
only active trigger is `push` with `branches-ignore: ['**']` and
`tags-ignore: ['**']`, and `workflow_dispatch` is commented out pending
owner-controlled enablement. It never starts, never reports a status and is not
a required check. A future self-hosted measurement needs actual runner
admission, resource isolation, security controls and execution steps, not only a
`runs-on` change. Nothing hosted measures or qualifies performance.

## Publication

`bash scripts/verify publication` prints the existing mechanism and publishes
nothing. `release.yml` needs a `v*` tag matching `Cargo.toml` and uses the
repository's crates.io and website-deploy secrets; `main-image.yml` pushes
`ghcr.io/context-graph-ai/contextdb-server:main` only after a successful `CI`
push run on `main` from this repository.

Website docs refresh: [`docs-dev.yml`](workflows/docs-dev.yml) (`Docs Dev`) runs on
every push to `dev` in this repository (and manually on `dev`), holds no
`GITHUB_TOKEN` scopes and sends the website a `docs-update` repository dispatch
with ref `refs/heads/dev`; it never runs for pull requests or forks. The website
builds the freshest `dev` HEAD at execution time, not the pushed commit, and its
six-hour schedule is only the fallback. `release.yml` sends the exact release
tag instead.

## Reading results

- **Failed `PR checks`**: open the job it names in its error line. Each test
  shard's artifact `test-<shard>-<attempt>` holds the log, executed test list
  and timing even on failure.
- **Skipped or cancelled**: any non-success of a required job fails `PR checks`.
  A skip is never a pass.
- **`integration / required integration results` green with a classified skip**: the classifier judged
  the change documentation- or performance-only; every other PR check still ran.
- **Pending `PR checks`**: jobs are still running; the long test shards and
  cross builds can take hours (timeouts are 330 min for shards, 180 min for
  build-type jobs). Timeouts are runaway protection, not latency limits.
- **Performance measurement: measurement pending** in the `impact` summary: the change may affect performance and a manual measurement
  is pending; it is not a failure, not a pass and not a required gate. See
  [`docs/performance/README.md`](../docs/performance/README.md).
- **`Performance measurement (manual guide)`** never appears as a run today; the
  workflow is dormant and cannot start.

Which checks GitHub *requires* before merging is a repository setting, not
something this directory controls. `PR checks` is designed to be the single
required context; until the owner sets it, a green run is evidence, not a merge
rule.

The installed oversized-transfer smoke declares a 512 MiB read budget for its
snapshot and key-inspection observers, which read the fixture's 64 MiB row.
The transport workload, crash checkpoints and durable-state comparisons are unchanged.

## Prerequisites for local runs

- Rust from [`rust-toolchain.toml`](../rust-toolchain.toml) (1.94.0 with clippy
  and rustfmt); `rustup` installs it automatically.
- `python3` (3.11+, `tomllib`) and `ripgrep` (`rg`) for the inventory and shard
  receipts.
- The installed smoke needs Bash and GNU `timeout` (`gtimeout` via
  `brew install coreutils` on macOS).
- Cross builds need the target via `rustup target add` and, for aarch64 Linux,
  `gcc-aarch64-linux-gnu` locally; hosted CI uses no apt: `scripts/ci-install-zig-aarch64.sh`
  downloads a version-pinned zig, verifies its SHA-256, and uses it as the aarch64 `cc`/`ar`/linker.
- Disk: the full suite builds the workspace and the redb fork into separate
  target directories (`target/` and `target/redb/`); hosted Linux jobs free
  preinstalled tooling first with [`ci-free-disk.sh`](../scripts/ci-free-disk.sh).
  Run one Cargo build at a time.

[`CONTRIBUTING.md`](../CONTRIBUTING.md) lists the equivalent plain Cargo commands.

## Security boundaries

PR, integration and performance workflows run with `contents: read`, use only
public sources, and receive no repository secrets, so fork pull requests run
the same checks. No workflow uses `pull_request_target`. Third-party actions are
pinned to commit SHAs. Secrets are used only by the publication workflows and
by `Flake Hunt` (issue filing with the built-in token). Caches
(`Swatinem/rust-cache`) hold rebuildable compiler output only; a cache miss must
still pass.

## Development binary delivery (`build.yml`)

[`ci.yml`](workflows/ci.yml) calls [`build.yml`](workflows/build.yml) from the
same commit through its `development-binaries` job, only after `PR checks`
succeeds on a canonical-repository push to `dev`. The original `build` release
compile and every correctness dependency remain required; delivery is the one
strictly validated auxiliary job outside the aggregate. The guard validates the
current CI run ID, attempt, workflow identity and successful aggregate through
the Actions API while the overall CI run is still in progress. It never waits
for that run to finish. Automatic delivery works from `dev` whichever branch is
the default; it requires no adoption on `main`.

`qualify` reads Actions metadata; `build` compiles, archives and smokes Linux
x86_64 default-feature CLI/server binaries with read-only permissions. It builds
the existing smoke driver separately into its own target directory and runs the
full installed durability/sync script against the exact unpacked payload; the
verifier is never shipped. Only `publish` can replace
assets on the `dev-latest` prerelease, and only that job joins the delivery
concurrency group. The caller grants contents write and Actions read; no identity
or attestation write permission is used. The publisher uses `queue: max`,
cancellation disabled, with capacity for 100 pending runs; new arrivals beyond
that bound can be cancelled by GitHub. Job-level queue acceptance is pending a
hosted pilot. actionlint 1.7.12 rejects that job-level `queue: max` key; its
parser failure is not a lint pass. Required CI has no actionlint invocation or
pin, so no lint compatibility shim applies. Instead the exact strict offline
semantic controls (`python3 scripts/ci-build-tests.py` plus
`python3 scripts/ci-required-tests.py`) reject missing, misplaced or unknown
queue keys and values; they do not validate every GitHub expression context.

The channel tag bootstraps once at the current default-branch head and never
moves; built-source identity comes from receipts and title/notes. Authenticated,
paginated discovery includes hidden drafts and refuses duplicate channels.
Each publication uploads a new write-once group named with the target, source
SHA's first 12 characters, run ID and attempt. Any existing group member refuses
publication before mutation; run copies are never clobbered or reused. The entire
group must pass downloaded-byte verification before stable assets follow in
archive, checksum, JSON receipt order, with a fresh dev-tip check before each
mutation. Metadata follows stable-byte verification; pruning follows successful
metadata publication and keeps the newest three complete owned run groups plus
any group whose receipt equals the current stable receipt, even if older.
Incomplete groups and unrelated assets are preserved. Consumers must cross-check
both sidecars against the archive; if stable verification fails, use the newest
complete run-named set. The [download recipe](../docs/download.md) explains
renaming fallback sidecars before verification.

For a manual retry, select the `dev` ref and provide its exact current SHA.
The workflow file must also be present on the repository's default branch for
GitHub to expose manual dispatch in the UI; that discovery requirement does not
affect automatic local reuse from `dev`. Manual dispatch requires exact-source
push CI with successful `PR checks` on the latest attempt of the selected run.
An overall failed run qualifies only when delivery failed and every unsuccessful
job belongs to `development-binaries`; a failed required or unrelated job refuses
delivery. Retry with `gh workflow run build.yml --repo context-graph-ai/contextdb
--ref dev -f sha=<full-current-dev-sha>` after the dispatch workflow is available.
A manual retry cannot bypass source qualification. No hosted build or download
has been verified for this preparation yet.

[Downloads](../docs/download.md) is the canonical download recipe, coverage,
identity/checksum contract, rolling-release limitations and offline control
commands. `ci.yml` correctness, the manual performance journey and stable
`release.yml` publication remain separate. No existing required check is removed
or satisfied by a development build.

## Local certificate maintenance (optional)

No private evidence paths or artifact downloads are needed. To refresh the optional
dedup certificate, capture source identity before local ordinary/nightly libtest lists
and ignored lists. This compiles and lists tests without executing their bodies:

```bash
proof_dir="$(mktemp -d)"
python3 -B scripts/ci-integration.py dedup-snapshot "$proof_dir"
read -r -a dedup_targets <<< "$(python3 -B scripts/ci-integration.py dedup-targets)"
for mode in ordinary nightly; do
  features=test-seams,iroh
  if [[ "$mode" == nightly ]]; then features=nightly-tests,test-seams,iroh; fi
  RUSTFLAGS='-D warnings' cargo test --locked -p contextdb-engine --features "$features" \
    "${dedup_targets[@]}" -- --list --test-threads=1 > "$proof_dir/$mode.list.txt" 2>&1
  RUSTFLAGS='-D warnings' cargo test --locked -p contextdb-engine --features "$features" \
    "${dedup_targets[@]}" -- --ignored --list --test-threads=1 > "$proof_dir/$mode.ignored.txt" 2>&1
done
python3 -B scripts/ci-integration.py regenerate-dedup "$proof_dir"
```

Regeneration checks complete target/case/ignored equality, literal helper closure and
unchanged source identity. Feature-bearing/dynamic/unresolved closures stay unqualified;
keep normal execution rather than inventing equality. Review the manifest diff. The
certificate is an optimization, so inability to regenerate does not block contribution.

The separate sync census guard remains mandatory to protect the exact oversized-case
exclusion. After a controlled change, review its 13-case inventory and update only the
three `SYNC_ROUTING_FINGERPRINTS` literals from this local command:

```bash
sha256sum crates/contextdb-engine/tests/sync_schema_transactions.rs \
  crates/contextdb-engine/tests/sync/a_received_schema_transaction_never_publishes_a_prefix.rs \
  crates/contextdb-engine/tests/sync/schema_migration_chunked_transport.rs
```

Run the focused routing controls after refreshing. The 12/1 normal and 13/0 plus
1/12 full-companion runtime summary guards remain mandatory; refreshing hashes does
not authorize dropping or renaming the oversized journey.

The published integration decision is immutable for its run. Regenerating a certificate
or changing flags after planning requires a new plan; a deduplicated run with stale proof
fails with a receipt rather than turning green with missing variants. Normal timeout caps
are runaway protection; the hard thirty-minute whole-gate budget still requires hosted
measurement including cold setup and disclosed queue behavior. Policy adoption remains
pending owner approval.

Normal integration alone partitions the three unchanged long-running acceptance cases:
transfer runs exactly f25 and f26; incremental pull runs exactly f27. Source
fingerprints and receipt case names/counts fail closed on inventory drift. Both retain
the old long-running test cache binding. Where each row runs is the reviewed job layout
in `ci-integration-targets.json`. Full qualification, release and PR acceptance commands
remain unchanged, and all three functional oracles remain required. The 54 jobs
still use at most four slots. The observed 1,555 seconds before f27 is partial
cost evidence, not a completion bound; a complete hosted pass within 30 minutes
remains unproved.

The existing full redb integration slice first runs its unchanged default-feature
suite, then runs six registered feature-gated targets in separate commands.
`named_root_capture_contract`, `reclaim_step_contract`,
`open_table_registry_allocations` and `admission_reads_are_bounded_by_the_format`
use exactly `contextdb-internal,test-seams`; `growth_after_compaction_contract` and `cache_residency`
use exactly `contextdb-internal`. All retain the same isolated redb target
directory, locked manifest and one test thread. Registration and ownership checks
reject missing, duplicate or wrongly featured targets. This adds no job and does
not establish a runtime pass.

Full qualification retains one execution owner per feature tuple for the 13
main schema replay cases: the dedicated full schema target. Its bounded sibling
runs separately and skips only that identical namespace in full mode, retaining
its one-row witness and its other workload-specific namespaces. Normal mode
keeps the main namespace in the bounded target because the full target is absent.
The main shared source hardcodes its 10,000-row fixture and does not consume the
wrappers' different row-count constants; the other bounded modules keep those
constants and their distinct workloads. The `maintained_search` shared module
is a helper with no test cases and needs no additional execution selection.

The impact classifier writes the complete path-class map to a JSON file. The planner
reads `PATH_CLASSES_FILE`; job outputs carry only its artifact locator. Cross-job
consumers download that artifact, and reusable integration accepts its name through
`path_classes_artifact`. No path-class payload is passed through an environment
variable, workflow input, or job output. Manual integration needs no artifact.

Every ignored test in the source tree must match
one registered path, test name and reason; conditional ignores are included.

## The packages under v2

`check.yml` runs on every pull request and every push to `dev` and `main`, and on
its nightly schedule or manual dispatch. Its Linux test leg checks the invariant
table in `v2/AGENTS.md` and the performance table against the workspace runner,
the test functions in the storage library's source that cargo fetched, and the SQL
scripts. Each performance row names a runnable guard or says “none yet”; every
backticked SQL path must exist.

The default debug run excludes `performance_bars.rs`; the existing pull-request release job
runs its import-write, season and reader-page-reuse checks alongside the scale and memory tests.
The release job also selects `a_killed_open_reads_the_log_and_last_commit_pages` from the
`crash` target; the default profile excludes that exact test and the release profile includes it.
The same routing applies to the standalone `DELETE` membership comparison from `counted_work`
and `purge::a_purge_leaves_no_copy_in_either_commit_slot` from `crash`.
These routes use `v2/.config/nextest.toml`; their timeout limits are unchanged.

The lint job checks formatting and clippy for the workspace, builds workspace
documentation with warnings denied, and runs `v2/fork-entry-points.sh`: every public
item the storage library `contextdb-redb` adds over redb 5.0.0 has a caller in the
store module. That library is tested in its own repository and named in
`v2/contextdb/Cargo.toml` by commit. It
permits exactly the seven allow attributes listed in `v2/AGENTS.md`, including the
one sleep in `system::pause` between tries of a wait the caller bounded.
Tests run on Linux x86-64, macOS and Linux ARM (`ubuntu-24.04-arm`). The old
engine's `ci.yml` ignores changes confined to `v2/`, `check.yml`,
`docs/performance/` and `scripts/ci-local.py`; any other changed path still starts
it. A change confined to performance documentation starts Check only; a change
to `crates/contextdb-core/src/lib.rs` starts both workflows.

On every pull request the release job uses each revision's own measurement program,
printing its revision and statement workload names. Workloads present at both the
merge base and head are compared; new workloads print their head figure without a
base comparison, while removing a base workload fails. Both builds use the same
compiler and target directory, and separate stores loaded outside Cachegrind. Instructions
per statement are `(I200 - I0) / 200`. Growth above 2% fails unless a commit
in the pull request range records `cost: <statement> +<measured percentage>% <reason>`.
The job prints each count; hosted durations remain job output, not a timing gate.

Both compilation roots are remapped to `/contextdb` with `--remap-path-prefix`,
so an identical tree builds the same binary at base and head.

Scheduled Check runs freeze the head and the last successful scheduled Check's
head before starting sixteen mutation shards. Each shard lists and tests its slice
of that immutable source diff with cargo-mutants and the `mutants` nextest
profile. Nextest imposes no termination count; cargo-mutants owns mutant
timeouts and reports them separately from caught and missed changes. Every shard
retains its outcome files, and an unreviewed surviving mutant fails the night.
There are currently no neutral exclusions in `v2/.cargo/mutants.toml`.

The largest historical diff listed 1,313 mutants (at most 83 per shard across
sixteen jobs). Each job has a 180-minute limit, allowing two minutes per mutant
and ten minutes of setup with room below the six-hour hosted cap. Missed and
timed-out mutants also have separate artifacts. Actual shard minutes and
outcomes are established by the scheduled run.

The release job also runs the 100,000-sighting recorded-work case and the
million-row memory ceiling. A separate Linux `scale` job runs the million-sighting
case on scheduled and manual runs. The `release` nextest profile selects these
three tests, allows six 300-second periods, and retries nothing; the default
profile excludes them. The existing nightly debug memory test remains. If the
first hosted release job exceeds fifteen minutes, move the release memory case
back to nightly first, then the 100,000-sighting case, as the performance design
requires. The duration is reported by the runner and is not a test assertion.

The documented-test comparison collects test lists with terminal colors disabled,
so colored CI output cannot become part of a test name.
