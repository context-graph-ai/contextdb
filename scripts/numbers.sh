#!/usr/bin/env bash
# Prints the numbers this workspace is held to, one per line as `name value unit`, for the
# commit it is run at:
#
#     ./scripts/numbers.sh
#
# Run it on a machine that is doing nothing else. It measures and judges no number, and nothing
# in the check runs it. It ends with an error when a folder it counts is missing. A number it
# could not take is printed as `unavailable`. It builds in release mode, works in a folder of
# its own under $TMPDIR and removes that folder when it is done. Packages cargo has downloaded
# before are not downloaded again, so the two build times leave the download out.
#
# Five groups of lines are taken on data the script is given, each in a variable of the
# environment, and are printed as `unavailable` without it:
#
#     SESSIONS=<folder>:<list file>:<count>           text files loaded one row a line: the
#                                                     first <count> names of the list, each a
#                                                     path under the folder
#     PASSAGES=<dump folder>:<answers folder>         a dump of search passages and the answers
#     PASSAGES_LARGE=<dump folder>:<answers folder>   recorded for it; a second, larger one;
#     PASSAGES_LARGER=<dump folder>:<answers folder>  and a third, larger still
#     NOTES=<data folder>                             texts and questions with their vectors
#
# The head of crates/contextdb/benches/speed/support/passages.rs says what a dump and its answers hold. A store's
# size is the bytes of every file in its folder after it was closed.
#
# Every time of a similarity search is taken by one thread, in a read session opened under the
# memory limit that `index_reader_limit` prints unless the line's name says another, and each
# group of such lines opens with a line ending in `_session` that says both. NUMBERS_LARGE=1
# adds five million generated sightings, which takes the better part of an hour and is run
# once for a landing; NUMBERS_FIND_LARGE=1 adds ten and twenty million, longer still, whose
# lines `sightings_10000000_find_...` and `sightings_20000000_find_...` end in the p95 of a find.
#
# IMPORT=<dump folder> takes the import of its first 100,008 passages on a 6 GiB machine
# (the lines `import_100008_...`: statements refused, wall time, the most `memory_used` showed
# and the most the process held), and IMPORT_OLD_WALL=<seconds> is the wall time of the same
# import on the old engine at contextdb 56dccfdc, printed beside it.
set -u
cd "$(dirname "$0")/.." || exit 1
scratch=$(mktemp -d) || exit 1
trap 'rm -rf -- "$scratch"' EXIT

minutes() { awk -v seconds="$1" 'BEGIN { printf "%.1f", seconds / 60 }'; }

# What the tree holds, counted the way the check counts it.
ls -d crates/contextdb/{src,tests/sql} crates/contextdb-cli/{src,tests} > /dev/null || exit 1
./scripts/line-counts.sh
if listed=$(cargo nextest list --workspace --locked --ignore-default-filter -T oneline 2>/dev/null); then
  # A test is one the runner lists, or one script file.
  echo "tests_listed $(($(printf '%s\n' "$listed" | grep -c .) + $(find crates/contextdb/tests/sql -name '*.sql' | wc -l))) tests"
else
  echo "tests_listed unavailable -"
fi

# The storage library against the redb that was published, in the version it is based on: cargo fetches that package and
# the fork this workspace names, and every line that differs under src/ is counted, on either side.
upstream=$(sed -n 's/^version = ".*+redb\.\(.*\)"/\1/p' Cargo.lock)
mkdir -p "$scratch/upstream/src"
: > "$scratch/upstream/src/lib.rs"
printf '[package]\nname = "upstream"\nversion = "0.0.0"\nedition = "2021"\n\n[dependencies]\nredb = "=%s"\n' "$upstream" > "$scratch/upstream/Cargo.toml"
published=$(cargo metadata --format-version 1 --manifest-path "$scratch/upstream/Cargo.toml" 2>/dev/null |
  grep -o "\"manifest_path\":\"[^\"]*/redb-$upstream/Cargo.toml\"" | head -n 1 | cut -d '"' -f 4)
fork=$(cargo metadata --format-version 1 --locked 2>/dev/null | jq -r '.packages[] | select(.name == "contextdb-redb") | .manifest_path' || true)
if [ -n "$published" ] && [ -n "$fork" ]; then
  echo "storage_library_changed_lines $(diff -rN "$(dirname "$published")/src" "$(dirname "$fork")/src" | grep -c '^[<>]') lines"
else
  echo "storage_library_changed_lines unavailable -"
fi

# The measuring programs are built as any program that uses the library is: in release mode
# with nothing added. This line says what compiler flags the environment adds, so that a
# number from a build made for one processor is not read as an ordinary build's.
flags="${RUSTFLAGS:-}${CARGO_ENCODED_RUSTFLAGS:+ $CARGO_ENCODED_RUSTFLAGS}${CARGO_BUILD_RUSTFLAGS:+ $CARGO_BUILD_RUSTFLAGS}"
echo "find_build_rustflags $(printf '%s' "${flags:-none}" | tr -s ' \037' '__') -"
# The first pass of an indexed search counts bits, with the processor's bit-count instruction
# where the processor says it has one: this line says which arm of that loop the times are of.
if grep -m 1 '^flags' /proc/cpuinfo 2>/dev/null | grep -qw popcnt; then
  echo "find_counting popcnt -"
else
  echo "find_counting plain -"
fi
echo "index_reader_limit $((1 << 30)) bytes"
echo "index_threads 1 threads"
bench() {
  local program=$1; shift
  cargo bench --quiet --locked -p contextdb --bench "$program" "$@"
}

# 20,000 notes of 1.6 KB, a million rows under a 64 MiB limit, and 20,000 vectors of 384
# numbers with the 10 nearest of 100 others.
bench commit -- notes "$scratch/readme" || echo "readme_measurements unavailable -"
bench import -- million "$scratch/million" || echo "million_measurements unavailable -"
bench vector_search -- small "$scratch/vectors" || echo "vectors_measurements unavailable -"
rm -rf -- "$scratch/readme" "$scratch/million" "$scratch/vectors"

# A flat open of an 8 GiB store.
bench open_store -- 8G "$scratch/opens" || echo "opens_measurements unavailable -"
rm -rf -- "$scratch/opens"

# Events delivered to connected sinks, and an INSERT every 10 ms for 5 s beside them: one sink,
# 100, 1,000, and 100 of which one takes 100 ms an event.
for sinks in "1 0 3000" "100 0 50" "1000 0 5" "100 1 50"; do
  read -r count slow events <<< "$sinks"
  bench sinks -- "$count" "$slow" "$events" 5 "$scratch/sinks" ||
    echo "sinks_${count}_measurements unavailable -"
  rm -rf -- "$scratch/sinks"
done

# Text files, one row a line: what was put in beside what the store takes.
if [ -n "${SESSIONS:-}" ]; then
  IFS=: read -r corpus list count <<< "$SESSIONS"
  bench import -- files "$corpus" "$list" "$count" "$scratch/sessions" ||
    echo "sessions_measurements unavailable -"
  rm -rf -- "$scratch/sessions"
else
  echo "sessions_measurements unavailable -"
fi

# Similarity search under each mode on generated vectors: a million of the index pilot's, then
# a million sightings; and five million sightings when asked, each large store also asked the
# find with a bound on the distance before it is removed.
bench vector_search -- index "$scratch/index" || echo "index_measurements unavailable -"
rm -rf -- "$scratch/index"
# Recall after a rebuild whose vectors' centre moved: 20,000 vectors built, the same negated
# written and built again, 100 questions of both kinds under each mode against EXACT.
bench vector_search -- rebuild 20000 "$scratch/rebuild" || echo "rebuild_measurements unavailable -"
rm -rf -- "$scratch/rebuild"
# Recall of one, several and all partitions: a million sightings over 1, 8 and 64 Contexts.
for contexts in 1 8 64; do
  bench vector_search -- sightings 1000000 --contexts "$contexts" "$scratch/contexts" ||
    echo "sightings_contexts_${contexts}_measurements unavailable -"
  rm -rf -- "$scratch/contexts"
done
if [ "${NUMBERS_LARGE:-}" = 1 ]; then
  bench vector_search -- sightings 5000000 "$scratch/index" ||
    echo "sightings_5000000_measurements unavailable -"
  bench vector_search -- bound 5000000 "$scratch/index/built" ||
    echo "sightings_5000000_bound_measurements unavailable -"
  rm -rf -- "$scratch/index"
fi

if [ "${NUMBERS_FIND_LARGE:-}" = 1 ]; then
  for rows in 10000000 20000000; do
    bench vector_search -- sightings "$rows" "$scratch/index" ||
      echo "sightings_${rows}_measurements unavailable -"
    bench vector_search -- bound "$rows" "$scratch/index/built" ||
      echo "sightings_${rows}_bound_measurements unavailable -"
    rm -rf -- "$scratch/index"
  done
fi
# The lines `synthetic_1000000_store_size_after_build` and `synthetic_1000000_store_size` are
# the million vectors' size once the index is built and again after the maintenance that
# follows it, the second at or under the first.

# Search passages: load, seal, build the index, search through SQL under each mode, and the
# answers beside the recorded ones. First 10,000 passages of one partition of the second
# dump; then each dump whole, the second and the third also with a tail written after the
# build, the first and the second also kept as reduced vectors.
if [ -n "${PASSAGES_LARGE:-}" ]; then
  bench vector_search -- single "${PASSAGES_LARGE%%:*}" "$scratch/passages" ||
    echo "single_measurements unavailable -"
  rm -rf -- "$scratch/passages"
else
  echo "single_measurements unavailable -"
fi
passages() {
  if [ -n "$2" ]; then
    bench vector_search -- passages "${2%%:*}" "${2#*:}" "$scratch/passages" "$3" ||
      echo "$1 unavailable -"
    rm -rf -- "$scratch/passages"
  else
    echo "$1 unavailable -"
  fi
}
passages passages_measurements "${PASSAGES:-}" sq8
passages passages_large_measurements "${PASSAGES_LARGE:-}" sq8,tail
passages passages_larger_measurements "${PASSAGES_LARGER:-}" tail

# The import of the first 100,008 passages of a dump under a 6 GiB machine's memory, 500 to a
# commit and a cycle after each, run under that much memory where systemd can limit it; then
# the first 10,000 alone; then the 100,008 again with a second 100,008 written on top of them
# in the same store (new ids, the lines `append_100008_...`).
if [ -n "${IMPORT:-}" ]; then
  exe=$(cargo build --quiet --release --locked -p contextdb \
    --bench import --message-format=json | grep -o '"executable":"[^"]*/import-[^"]*"' | tail -n 1 | cut -d '"' -f 4)
  limit=()
  command -v systemd-run > /dev/null && limit=(systemd-run --user --scope --quiet -p MemoryMax=6G -p MemorySwapMax=0)
  if [ -n "$exe" ]; then
    "${limit[@]}" "$exe" passages "$IMPORT" 100008 "$scratch/import" find || echo "import_100008_measurements unavailable -"
    rm -rf -- "$scratch/import"
    "${limit[@]}" "$exe" passages "$IMPORT" 10000 "$scratch/import" || echo "import_10000_measurements unavailable -"
    rm -rf -- "$scratch/import"
    "${limit[@]}" "$exe" append "$IMPORT" 100008 "$scratch/import" || echo "append_100008_measurements unavailable -"
  else
    echo "import_100008_measurements unavailable -"
  fi
  rm -rf -- "$scratch/import"
  if [ -n "${IMPORT_OLD_WALL:-}" ]; then
    echo "import_100008_old_engine_wall $IMPORT_OLD_WALL s"
  else
    echo "import_100008_old_engine_wall unavailable -"
  fi
else
  echo "import_100008_measurements unavailable -"
fi

# One commit beside the drive's own sync, sorts that do not fit in memory, adding links where
# loops are forbidden, and a read with and without access rights.
bench commit -- synced 1000 "$scratch/commits" || echo "commits_measurements unavailable -"
bench large_sorts -- "$scratch/sorts" || echo "spill_measurements unavailable -"
bench graph -- "$scratch/graph" || echo "dag_measurements unavailable -"
bench access_rights -- "$scratch/rights" || echo "grants_measurements unavailable -"
rm -rf -- "$scratch/commits" "$scratch/sorts" "$scratch/graph" "$scratch/rights"
# The second dump in Context Graph's own tables, and an exact command looked up among those of
# every session file of the SESSIONS folder's `files`.
if [ -n "${PASSAGES_LARGE:-}" ]; then
  bench vector_search -- declared "${PASSAGES_LARGE%%:*}" "${PASSAGES_LARGE#*:}" "$scratch/declared" ||
    echo "declared_measurements unavailable -"
  rm -rf -- "$scratch/declared"
else
  echo "declared_measurements unavailable -"
fi
if [ -n "${SESSIONS:-}" ]; then
  bench key_lookup -- "${SESSIONS%%:*}/files" "$scratch/anchors" || echo "anchors_measurements unavailable -"
  rm -rf -- "$scratch/anchors"
else
  echo "anchors_measurements unavailable -"
fi

# Searches by words and by meaning over a million notes, in a store without a word index and in
# its copy with one. The head of crates/contextdb/benches/speed/word_search.rs says what NOTES holds.
if [ -n "${NOTES:-}" ]; then
  words() { bench word_search -- "$@" || echo "word_search_${1}_measurements unavailable -"; }
  words make "$NOTES" 1037484 "$scratch/notes"
  words index "$scratch/notes" "$scratch/indexed"
  words ask "$NOTES" "$scratch/indexed" rare_count rare_rows common_count common_rows everywhere_count \
    everywhere_rows later_count later_rows the_count the_rows phrase_rows words page page_two_vectors \
    page_fact_nearness
  for write in save thousand pending purge update change; do
    words "$write" "$NOTES" "$scratch/indexed" "$scratch/written"
  done
  rm -rf -- "$scratch/notes" "$scratch/indexed" "$scratch/written"
else
  echo "word_search_measurements unavailable -"
fi

# The Context Graph branch, CG_BRANCH=<checkout>, checked against this tree's library: the
# compiler's errors, and the call sites still fenced for each later step.
if [ -n "${CG_BRANCH:-}" ]; then
  mkdir -p "$scratch/cg"
  tar -C "$CG_BRANCH" --exclude=./target -cf - . | tar -xf - -C "$scratch/cg"
  sed -i "s#path = \"[^\"]*/\(v2\|crates\)/contextdb\"#path = \"$PWD/crates/contextdb\"#" "$scratch/cg/Cargo.toml"
  cargo check --manifest-path "$scratch/cg/Cargo.toml" --workspace --all-targets --keep-going > "$scratch/cg.log" 2>&1
  echo "cg_branch_errors $(grep -E '^error(\[|:)' "$scratch/cg.log" | grep -cv 'could not compile') errors"
  for step in 3 5 6 7 8; do
    echo "cg_branch_fenced_step$step $(grep -r -o "cfg(lean_step$step)" "$scratch/cg/crates" | wc -l) sites"
  done
else
  echo "cg_branch_measurements unavailable -"
fi

# From a fresh clone to a green `cargo nextest run` and the doc tests: nothing built before.
start=$SECONDS
if CARGO_TARGET_DIR="$scratch/fresh" cargo nextest run --workspace --locked > "$scratch/fresh.log" 2>&1 && CARGO_TARGET_DIR="$scratch/fresh" cargo test --workspace --locked --doc >> "$scratch/fresh.log" 2>&1; then
  echo "fresh_clone_to_green_test $(minutes $((SECONDS - start))) min"
else
  echo "fresh_clone_to_green_test unavailable -"
fi

# The first build of a program that embeds the library: the README's first program.
mkdir -p "$scratch/embed/src"
awk '/^```rust/ { block++; next } /^```$/ && block == 1 { exit } block == 1' crates/contextdb/README.md > "$scratch/embed/src/main.rs"
printf '[package]\nname = "embed"\nversion = "0.0.0"\nedition = "2024"\n\n[dependencies]\ncontextdb = { path = "%s/crates/contextdb" }\n' "$PWD" > "$scratch/embed/Cargo.toml"
start=$SECONDS
if CARGO_TARGET_DIR="$scratch/embed-target" cargo build --release --manifest-path "$scratch/embed/Cargo.toml" > "$scratch/embed.log" 2>&1; then
  echo "embed_first_build $((SECONDS - start)) s"
  echo "embed_packages $(grep -c '^\[\[package\]\]' "$scratch/embed/Cargo.lock") packages"
  echo "embed_program_size $(awk -v bytes="$(wc -c < "$scratch/embed-target/release/embed")" 'BEGIN { printf "%.1f", bytes / 1048576 }') MiB"
else
  echo "embed_first_build unavailable -"
fi
