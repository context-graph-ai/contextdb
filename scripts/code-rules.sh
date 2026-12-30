#!/usr/bin/env bash
# The rules of the code that no compiler or lint can check. Each names the lines that break it and
# what to do about them.
#
#   ./scripts/code-rules.sh <rule> ...
#
#   file-length     no shipped file is longer than 1,500 lines
#   test-only-code  shipped code has no name or feature made for a test
#   every-job       each match on the maintenance jobs names every job
#   lints-off       no lint is switched off beyond the thirteen places that need it
#   one-version     pages and workflows name the versions that Cargo.toml and nextest.toml name
#   model-links     the models in models/ and the code they describe name each other
#   module-pages    each module of the library has a page that a reader finds his way in
#   ignored-tests   no test is ignored (needs cargo-nextest)
#
# .github/workflows/ci.yml runs each rule as a step of its own.
set -eo pipefail
cd "$(dirname "$0")/.."
sources=(crates/contextdb/src crates/contextdb-cli/src)

file-length() {
  # user_texts.rs is one list of texts, read by the name of an entry, and is as long as the list.
  find "${sources[@]}" -name '*.rs' ! -name tests.rs ! -name user_texts.rs -exec awk '
    FNR == 1501 { print "error: " FILENAME " is longer than 1,500 lines\nhelp: move one thing that it does to a file of its own, named for that thing"; bad = 1 }
    END { exit bad }
  ' {} +
}

test-only-code() {
  # The maintenance test controls are the one place that may use the test-util feature.
  find "${sources[@]}" -name '*.rs' ! -name tests.rs -exec awk '
    FILENAME == "crates/contextdb/src/maintenance/test_util.rs" { gsub(/feature = "test-util"/, "") }
    /_for_test|test[-_]seam|feature *= *"test/ { print "error: " FILENAME ":" FNR " is shipped code made for a test: " $0 "\nhelp: let the test use what a user has, or put this in a file called tests.rs"; bad = 1 }
    END { exit bad }
  ' {} +
}

every-job() {
  # The first lint is silent where a wildcard stands for one job only; the second is not.
  for lint in wildcard_enum_match_arm match_wildcard_for_single_variants; do
    test "$(grep -Fc "#[deny(clippy::$lint)]" crates/contextdb/src/maintenance/jobs.rs)" -eq 3 || { echo "error: maintenance/jobs.rs has to deny $lint at each of its three matches"; exit 1; }
  done
}

lints-off() {
  found=$(grep -rnE --include='*.rs' '#!?\[ *(allow|expect) *\(' crates/contextdb crates/contextdb-cli)
  if test "$(wc -l <<< "$found")" -ne 13 || grep -qE '#!?\[ *expect *\(' <<< "$found"; then
    printf '%s\n' "$found" "error: a lint is switched off in another place than the thirteen that need it" "help: change the code so that the lint holds"
    exit 1
  fi
}

one-version() {
  local rust nextest wrong
  rust=$(sed -n 's/^rust-version = "\(.*\)"/\1/p' Cargo.toml)
  nextest=$(sed -n 's/^nextest-version = "\(.*\)"/\1/p' .config/nextest.toml)
  test -n "$rust" && test -n "$nextest" || { echo "error: Cargo.toml has to name rust-version, and .config/nextest.toml nextest-version"; exit 1; }
  # The runs under docs/performance/ say what they were measured with, and stay as they are.
  wrong=$(git grep -noE '(Rust|cargo \+|toolchain install) ?[0-9]+(\.[0-9]+)+' -- '*.md' '*.yml' '*.sh' '*.rs' ':!docs/performance' | grep -vE "(Rust|cargo \+|toolchain install) ?${rust//./\\.}$" || true
    git grep -noE 'nextest(@| --version )[0-9]+(\.[0-9]+)*' | grep -vE "nextest(@| --version )${nextest//./\\.}$" || true)
  test -z "$wrong" || { printf 'error: these name another version than Cargo.toml (Rust %s) or .config/nextest.toml (nextest %s):\n%s\nhelp: change them, or the one place that names the version\n' "$rust" "$nextest" "$wrong"; exit 1; }
}

model-links() {
  local bad=0 model line path name source
  # A model names what it describes as `// maintenance/jobs.rs: start, steps`.
  while IFS= read -r line; do
    model=${line%%:*}
    if [[ ! "$line" =~ //\ ([a-z_/]+\.rs):\ ([a-z_A-Z]+(,\ [a-z_A-Z]+)*)$ ]]; then
      printf 'error: %s\nhelp: name the file and the functions, as in // maintenance/jobs.rs: start, steps, with no line number\n' "$line"; bad=1; continue
    fi
    path="crates/contextdb/src/${BASH_REMATCH[1]}"
    for name in ${BASH_REMATCH[2]//,/}; do
      grep -qsE "(fn|const|struct|enum) $name\b" "$path" || { printf 'error: %s names %s, which is not in %s\nhelp: read what became of it, bring the model up to date, and run models/check.sh\n' "$model" "$name" "$path"; bad=1; }
    done
  done < <(grep -rn --include='*.qnt' '\.rs' models)
  # The code names the model as `// Model: models/memory_limit/background_jobs.qnt`.
  source=$(grep -rhoE --include='*.rs' '// Model: .*' "${sources[@]}" | sed 's/^\/\/ Model: //' | sort -u || true)
  while IFS= read -r model; do
    test -z "$model" || test -f "$model" || { printf 'error: a // Model: line names %s, which is not there\n' "$model"; bad=1; }
  done <<< "$source"
  while IFS= read -r model; do
    grep -qxF "$model" <<< "$source" || { printf 'error: no code names %s\nhelp: add // Model: %s above the function that it describes\n' "$model" "$model"; bad=1; }
    grep -qF "(${model#models/})" models/README.md || { printf 'error: models/README.md does not list %s\n' "$model"; bad=1; }
  done < <(find models -name '*.qnt' -not -path '*/node_modules/*')
  return "$bad"
}

module-pages() {
  # A page has the four headings in this order, and the page of the library links to it.
  local want module page bad=0
  want=$'## What it does\n## What it never does\n## Where a change goes\n## What must stay true'
  for module in crates/contextdb/src/*/; do
    module=$(basename "$module"); page=crates/contextdb/src/$module/AGENTS.md
    test -f "crates/contextdb/src/$module/mod.rs" || continue
    test -f "$page" || { echo "error: the module $module has no page"; echo "help: write $page, like the ones beside it"; bad=1; continue; }
    test "$(grep '^## ' "$page")" = "$want" || { echo "error: $page has other headings than the pages beside it"; echo "help: give it these four, in this order:"; echo "$want"; bad=1; }
    grep -qF "(src/$module/AGENTS.md)" crates/contextdb/AGENTS.md || { echo "error: crates/contextdb/AGENTS.md does not name $module"; echo "help: add it to the table of modules"; bad=1; }
  done
  return $bad
}

ignored-tests() {
  ignored=$(cargo nextest list --color never --workspace --locked --ignore-default-filter --run-ignored only -T oneline)
  test -z "$ignored" || { printf 'error: nothing runs these ignored tests:\n%s\nhelp: mend each, or delete it when its promise is gone\n' "$ignored"; exit 1; }
}

test "$#" -gt 0 || { sed -n '2,/^set /p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2; }
for rule in "$@"; do
  case "$rule" in
    file-length|test-only-code|every-job|lints-off|one-version|model-links|module-pages|ignored-tests) "$rule" ;;
    *) echo "error: there is no rule named $rule"; exit 2 ;;
  esac
done
