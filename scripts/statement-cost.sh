#!/usr/bin/env bash
# Does this change make a statement dearer? Counts the processor instructions of each statement of
# crates/contextdb/benches/instruction_count/statement_cost.rs before and after the change, and refuses a rise of
# more than 2%. Instructions and not time: a hosted machine's speed changes, its count does not.
#
# The `instruction-count` job of .github/workflows/ci.yml runs it. By hand, which compares with
# where the work left `dev`: python3 scripts/ci-local.py --only instruction-count
#
# It needs valgrind, jq and gh, and in the environment RUNNER_TEMP (an empty folder) and either
# BASE_SHA (the base of a pull request) or BEFORE_SHA, GITHUB_REPOSITORY and GITHUB_REF_NAME (a push).
set -eo pipefail

# A pull request is compared with where it left its base. A push is compared with the newest
# commit beneath it whose own push passed this workflow, so a refused rise is refused
# again until it is gone or accepted. When none passed, it is the commit that stood on
# the branch before (GitHub gives it by its id also after a rewrite), and for a new
# branch where it left dev.
head=$(git rev-parse HEAD)
base=
if test -n "$BASE_SHA"; then
  base=$(git merge-base "$BASE_SHA" HEAD)
else
  passed=$(gh run list --repo "$GITHUB_REPOSITORY" --workflow ci.yml --branch "$GITHUB_REF_NAME" --event push --status success --limit 100 --json headSha --jq '.[].headSha')
  for commit in $passed; do
    if test "$commit" != "$head" && git merge-base --is-ancestor "$commit" HEAD 2>/dev/null; then base=$commit; break; fi
  done
  if test -z "$base"; then
    if git cat-file -e "$BEFORE_SHA^{commit}" 2>/dev/null || git fetch origin "$BEFORE_SHA"; then
      base=$(git rev-parse "$BEFORE_SHA")
    else
      base=$(git merge-base origin/dev HEAD)
    fi
  fi
fi
# Only scripts/ci-local.py sets COMPARE_WITH_ITSELF, to measure how far equal code differs.
if test "$base" = "$head" && test -z "${COMPARE_WITH_ITSELF:-}"; then echo "nothing to compare with: the base is the pushed commit itself, $base"; exit 1; fi
export CARGO_TARGET_DIR="$RUNNER_TEMP/statement-target"
git worktree add --detach "$RUNNER_TEMP/base" "$base"
for tree in base head; do
  tree_root="$PWD"
  if test "$tree" = base; then tree_root="$RUNNER_TEMP/base"; fi
  echo "$tree uses its own measurement program at $(git -C "$tree_root" rev-parse HEAD)"
  # Each revision is measured by its own program. Before the programs moved to benches/ it was
  # examples/measure.rs, called with the word `statements` first.
  source=$(git -C "$tree_root" ls-files '*/contextdb/benches/instruction_count/statement_cost.rs'); kind=bench; first=()
  if test -z "$source"; then
    source=$(git -C "$tree_root" ls-files '*/contextdb/examples/measure.rs'); kind=example; first=(statements)
  fi
  if test "$tree" = base && test -z "$source"; then
    : > "$RUNNER_TEMP/$tree-workloads"
    echo "$tree has no measurement program"
    continue
  fi
  test -f "$tree_root/$source"
  crate=${source%/benches/*}; crate=${crate%/examples/*}
  awk -F'"' '/^fn statements\(/ {inside=1} inside && /^[[:space:]]*"/ && /[[:space:]]=>[[:space:]]/ {sub(/=>.*/, ""); for (i=2; i<=NF; i+=2) print $i} inside && /^}/ {exit}' "$tree_root/$source" | sort -u > "$RUNNER_TEMP/$tree-workloads"
  if ! test -s "$RUNNER_TEMP/$tree-workloads"; then echo "$tree has no statement workloads"; continue; fi
  program=$(basename "$source" .rs)
  built=$(RUSTFLAGS="--remap-path-prefix=$tree_root=/contextdb" cargo build --manifest-path "$tree_root/$crate/Cargo.toml" --release --locked -p contextdb "--$kind" "$program" --message-format=json-render-diagnostics | jq -r --arg name "$program" 'select(.reason == "compiler-artifact" and .target.name == $name) | .executable')
  cp "$built" "$RUNNER_TEMP/measure-$tree"
  "$RUNNER_TEMP/measure-$tree" "${first[@]}" build "$RUNNER_TEMP/store-$tree"
  while IFS= read -r which; do
    repetitions=200; case "$which" in vector_purge_*|parent_expiry_*) repetitions=1;; esac
    for n in 0 "$repetitions"; do
      valgrind --tool=cachegrind --cache-sim=no --cachegrind-out-file="$RUNNER_TEMP/$tree-$which-$n.cg" "$RUNNER_TEMP/measure-$tree" "${first[@]}" "$which" "$RUNNER_TEMP/store-$tree" "$n"
    done
  done < "$RUNNER_TEMP/$tree-workloads"
done
comm -23 "$RUNNER_TEMP/base-workloads" "$RUNNER_TEMP/head-workloads" > "$RUNNER_TEMP/dropped-workloads"
if test -s "$RUNNER_TEMP/dropped-workloads"; then echo "Dropped workloads:"; cat "$RUNNER_TEMP/dropped-workloads"; exit 1; fi
comm -13 "$RUNNER_TEMP/base-workloads" "$RUNNER_TEMP/head-workloads" > "$RUNNER_TEMP/new-workloads"
if test -s "$RUNNER_TEMP/new-workloads"; then echo "Not compared, because the base does not measure them:"; cat "$RUNNER_TEMP/new-workloads"; fi
git log --format=%B "$base..HEAD" > "$RUNNER_TEMP/cost-messages.txt"
failed=0
while IFS= read -r which; do
  repetitions=200; case "$which" in vector_purge_*|parent_expiry_*) repetitions=1;; esac
  head_count=$(sed -n 's/^summary: //p' "$RUNNER_TEMP/head-$which-0.cg" "$RUNNER_TEMP/head-$which-$repetitions.cg" | awk -v OFMT=%.15g -v n="$repetitions" 'NR == 1 {zero=$1} NR == 2 {print ($1-zero)/n}')
  printf '%s\n' "$head_count" > "$RUNNER_TEMP/$which.ir"
  case "$which" in keyed_find) ceiling=180000 ;; json_filter) ceiling=2040000 ;; *) ceiling=0 ;; esac
  if test "$ceiling" -gt 0 && ! awk -v count="$head_count" -v cap="$ceiling" 'BEGIN {exit !(count > 0 && count <= cap)}'; then
    printf 'error: %s takes %s instructions, and may take %s\nhelp: make it cheaper; a cost: line does not lift this limit\n' "$which" "$head_count" "$ceiling"
    failed=1
  fi
  if ! grep -Fxq "$which" "$RUNNER_TEMP/base-workloads"; then
    awk -v count="$head_count" 'BEGIN {exit !(count > 0)}'
    echo "$which: new workload, $head_count instructions per statement at head; no base figure"
    continue
  fi
  counts=()
  for tree in base head; do
    counts+=("$(sed -n 's/^summary: //p' "$RUNNER_TEMP/$tree-$which-0.cg" "$RUNNER_TEMP/$tree-$which-$repetitions.cg" | awk -v OFMT=%.15g -v n="$repetitions" 'NR == 1 {zero=$1} NR == 2 {print ($1-zero)/n}')")
  done
  change=$(awk -v base="${counts[0]}" -v head="${counts[1]}" 'BEGIN {if (base <= 0 || head <= 0) exit 1; printf "%.1f", 100*(head/base-1)}')
  echo "$which: ${counts[1]} instructions per statement against ${counts[0]} at base ($change%, limit 2%)"
  # Two counts of one commit differ, so a cost line holds within one percentage point of the
  # measured change. The last digits of a decimal difference are not exact: hence 1.001.
  if awk -v base="${counts[0]}" -v head="${counts[1]}" 'BEGIN {exit !(head > base*1.02)}' && ! awk -v which="$which" -v change="$change" '/^cost: / && $2 == which && $3 ~ /^\+[0-9]+(\.[0-9]+)?%$/ && NF > 3 {off = $3 - change; if (off < 1.001 && off > -1.001) found=1} END {exit !found}' "$RUNNER_TEMP/cost-messages.txt"; then
    printf 'error: %s takes %s%% more instructions than at the base; 2%% is allowed\nhelp: make it cheaper, or say why it is worth it, on a line of a commit message: cost: %s +%s%% <the reason>\n' "$which" "$change" "$which" "$change"
    failed=1
  fi
done < "$RUNNER_TEMP/head-workloads"
for pair in vector_purge parent_expiry; do
  awk 'NR == 1 {small=$1} NR == 2 {exit !(small > 0 && $1 > 0 && $1 <= 2.5*small)}' "$RUNNER_TEMP/${pair}_small.ir" "$RUNNER_TEMP/${pair}_large.ir" || {
    printf 'error: %s takes over 2.5 times the instructions in the large store that it takes in the small one\nhelp: let it read only what it removes, and not the whole table\n' "$pair"
    failed=1
  }
done
test "$failed" -eq 0
