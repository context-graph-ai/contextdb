#!/usr/bin/env bash
# Do the pages name tests and files that exist? Every AGENTS.md, README.md, docs/ and skills/ name the test that
# holds a promise. This refuses a name that no test has, and a row of the table in
# docs/performance/README.md that names no test and does not say "none yet".
#
# The `test` job of .github/workflows/ci.yml runs it. It needs cargo-nextest and jq.
set -eo pipefail
RUNNER_TEMP=${RUNNER_TEMP:-$(mktemp -d)}

export LC_ALL=C
fork=$(cargo metadata --format-version 1 --locked | jq -r '.packages[] | select(.name == "contextdb-redb") | .manifest_path | rtrimstr("/Cargo.toml")')
{ cargo nextest list --color never --workspace --locked --ignore-default-filter -T oneline | sed 's/.*[: ]//'; find "$fork/src" "$fork/tests" -name '*.rs' -exec awk '/#\[test\]/ {t=1; next} t && /fn [a-z]/ {sub(/.*fn /, ""); sub(/[(<].*/, ""); print; t=0}' {} +; find crates/contextdb/tests/sql -name '*.sql' -exec basename {} .sql \;; } | sort -u > "$RUNNER_TEMP/listed-guards"
# Every page for whoever changes the code, and the promised speeds.
mapfile -t pages < <(git ls-files -co --exclude-standard -- AGENTS.md '*/AGENTS.md' docs/performance/README.md)
tick=$(printf '\140'); grep -hoE "${tick}[a-z][a-z0-9]*(_[a-z0-9]+){3,}${tick}" "${pages[@]}" | tr -d '\140' > "$RUNNER_TEMP/named-guards"
grep -rhoE --include='*.md' '<!-- enforced by: [^>]*-->' README.md AGENTS.md docs skills crates | sed -E 's/^<!-- enforced by: //; s/ -->$//' | tr ',' '\n' | sed -E 's/^ +//; s/\.sql$//' >> "$RUNNER_TEMP/named-guards"
sort -u -o "$RUNNER_TEMP/named-guards" "$RUNNER_TEMP/named-guards"
{
  # Each page's anchor names the tests or SQL scripts that hold the sentence above it; an
  # anchor is one line, so a malformed one fails here rather than being read as none.
  grep -rnE --include='*.md' '<!--[^>]*enforced' README.md AGENTS.md docs skills crates | grep -vE ':[0-9]+: *<!-- enforced by: [a-z0-9_.]+(, [a-z0-9_.]+)* -->$' | sed 's/.*/error: this line cannot be read: &\nhelp: write it on one line, as <!-- enforced by: name_of_a_test, script.sql -->/' || true
  comm -23 "$RUNNER_TEMP/named-guards" "$RUNNER_TEMP/listed-guards" | sed 's/.*/error: a page names the test &, and there is none\nhelp: if you renamed or split it, write the new names on the page/'
  grep -hoE "${tick}[^${tick}]+\.sql${tick}" "${pages[@]}" | tr -d '\140' | sort -u | while IFS= read -r path; do test -f "$path" || test -f "crates/contextdb/tests/sql/$path" || test -f "crates/contextdb/tests/$path" || printf 'error: a page names the script %s, and it is not there\nhelp: write its new place on the page\n' "$path"; done
  # A file of this repository is named by the end of its path, and a shared one in tests/support/ with that
  # folder, because many have the name of a test file. The storage library's tests are not here.
  git ls-files -co --exclude-standard | sed 's|^|/|' > "$RUNNER_TEMP/files"
  grep -hoE "${tick}[A-Za-z0-9_./-]+\.rs${tick}" "${pages[@]}" | tr -d '\140' | grep -v '^tests/contextdb_' | sort -u | while IFS= read -r path; do awk -v end="/$path" 'substr($0, length($0) - length(end) + 1) == end && (!/\/tests\/support\// || end ~ /support\//) { found = 1 } END { exit !found }' "$RUNNER_TEMP/files" || printf 'error: a page names the file %s, and it is not there\nhelp: write its new place on the page\n' "$path"; done
  grep -q '^| \*\*' docs/performance/README.md || printf 'error: docs/performance/README.md has no table of performance bars\nhelp: put the table back; a bar is a line that begins with | **\n'
  awk -F'|' '/^\| \*\*/ {print $3}' docs/performance/README.md | sed -E "/none yet/Id; /${tick}([a-z][a-z0-9]*(_[a-z0-9]+){3,}|[^${tick}]+\.sql)${tick}/d; s/.*/error: this performance bar names no test: &\nhelp: name the test that holds it in docs\/performance\/README.md, or write \"none yet\"/"
} > "$RUNNER_TEMP/page-errors"
cat "$RUNNER_TEMP/page-errors"
test ! -s "$RUNNER_TEMP/page-errors"
