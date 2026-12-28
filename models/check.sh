#!/usr/bin/env bash
# Checks the models: each promise holds, and each copy broken on purpose breaks the promise it should.
#
#   ./models/check.sh                   every folder
#   ./models/check.sh memory_limit      one folder
#   ./models/check.sh --keep group_commit   checks nothing, and makes the kept steps of a folder again
#
# It needs Node, Java 17 or newer and, once, `npm ci --prefix models/tools`. The first run downloads the
# checker to QUINT_HOME (~/.quint). Two checks run at once, each with two processors and 2 GB;
# CHECKS_AT_ONCE changes that. The logs stay when a check fails.
#
# The checks.sh of a folder lists its checks with three words:
#   holds  <file> <module> <kind> <promise>
#   breaks <file> <module> <kind> <promise> <text> <broken text>
#   kept   <file> <module> <steps> <number of steps>
# <kind> is invariant or temporal. The text stands in exactly one place of the file. The kept steps are
# those of one run of the model, with the same choices on every machine, and a Rust test takes them too.
set -eo pipefail
cd "$(dirname "$0")"
quint="$PWD/tools/node_modules/.bin/quint"
test -x "$quint" || { printf 'error: Quint is not installed\nhelp: npm ci --prefix models/tools\n'; exit 2; }
at_once=${CHECKS_AT_ONCE:-2}
work=$(mktemp -d)
echo '{"workers":2,"maxHeap":"-Xmx2g","stackSize":"-Xss4m"}' > "$work/tlc.json"
number=0
keeps_only=
if test "$1" = --keep; then keeps_only=1; shift; fi
port=$((20000 + RANDOM % 10000)) # its own, so that two copies of the repository can be checked at once

# One check: Quint has to end as wanted and also say why, so a crash is never a violation.
check() {
  local number=$1 wanted=$2 label=$3 file=$4 module=$5 kind=$6 promise=$7
  local place="$work/$number" status=0 said verdict=ok started=$SECONDS
  (cd "$place" && timeout 600 "$quint" verify "$file" --backend tlc --main "$module" "--$kind" "$promise" \
    --server-endpoint "localhost:$((port + number))" --tlc-config "$work/tlc.json" --verbosity 3) \
    > "$place/log" 2>&1 || status=$?
  if test "$wanted" = holds; then
    said='^\[ok\] No violation found'
    test "$status" -eq 0 || verdict=WRONG
  else
    said="^Error: (Temporal property|Invariant) .*violated"
    test "$status" -eq 1 || verdict=WRONG
  fi
  grep -qE "$said" "$place/log" || verdict=WRONG
  test "$verdict" = ok || touch "$work/failed"
  printf '%-5s %4ss  %s\n' "$verdict" "$((SECONDS - started))" "$label"
  test "$verdict" = ok || tail -n 20 "$place/log" | sed 's/^/        /'
}

queue() {
  # The first check runs alone: it may have to download the checker.
  test "$number" -ne 1 || wait
  number=$((number + 1))
  mkdir "$work/$number"
  while test "$(jobs -rp | wc -l)" -ge "$at_once"; do wait -n; done
}

holds() {
  test -z "$keeps_only" || return 0
  queue
  cp "$folder"/*.qnt "$work/$number/"
  check "$number" holds "$folder/$1 $2: $4" "$@" &
}

breaks() {
  test -z "$keeps_only" || return 0
  local file=$1 module=$2 promise=$4 text=$5 broken=$6 whole
  queue
  whole=$(< "$folder/$file")
  local rest=${whole#*"$text"}
  if test "$rest" = "$whole" || test "${rest#*"$text"}" != "$rest"; then
    printf 'error: the text to break does not stand once in %s: %s\n' "$folder/$file" "$text"
    touch "$work/failed"
    return
  fi
  cp "$folder"/*.qnt "$work/$number/"
  printf '%s\n' "${whole%%"$text"*}$broken$rest" > "$work/$number/$file"
  check "$number" breaks "$folder/$file $module: $promise, with ‹$text› changed to ‹$broken›" "$file" "$module" "$3" "$promise" &
}

# Makes the steps again, one line for each, and compares them with the kept ones.
steps() {
  local place=$1 file=$2 module=$3 kept=$4 number=$5 verdict=ok
  (cd "$place" && "$quint" run "$file" --main "$module" --backend typescript --seed 1 --max-samples 1 \
    --max-steps "$number" --verbosity 0 --out-itf run.json && node -e '
      const plain = (name, value) => name === "#meta" ? undefined : value?.["#bigint"] ? Number(value["#bigint"]) : value
      console.log("# Made from " + process.argv[1] + " by ./models/check.sh --keep " + process.argv[2])
      for (const state of JSON.parse(fs.readFileSync("run.json"), plain).states) console.log(JSON.stringify(state))
    ' "$file" "$folder" > steps) > "$place/log" 2>&1 || { verdict=WRONG; cat "$place/log"; }
  if test "$verdict$keeps_only" = ok1; then cp "$place/steps" "$folder/$kept"; fi
  cmp -s "$place/steps" "$folder/$kept" || verdict=WRONG
  printf '%-5s        %s\n' "$verdict" "$folder/$file $module: the steps in $kept"
  test "$verdict" = WRONG || return 0
  touch "$work/failed"
  diff "$folder/$kept" "$place/steps" | head -n 5 || true
  printf 'help: %s describes what the code does, and now it says something else. Read why it was changed. Was the\n' "$file"
  printf 'code to change with it? Then change the code first. The kept steps are made again last, with\n'
  printf './models/check.sh --keep %s, and the Rust test that takes them has to pass.\n' "$folder"
}

kept() {
  queue
  cp "$folder"/*.qnt "$work/$number/"
  steps "$work/$number" "$@" &
}

folders=("$@")
test "$#" -gt 0 || folders=(*/checks.sh)
for folder in "${folders[@]}"; do
  folder=${folder%/checks.sh}
  # shellcheck source=/dev/null
  source "$folder/checks.sh"
done
wait
if test -e "$work/failed"; then echo "error: a check did not end as it should; the logs are in $work"; exit 1; fi
echo "$number checks ended as they should"
rm -rf -- "$work"
