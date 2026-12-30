#!/usr/bin/env bash
# Releases the library and the shell.
#
#   ./scripts/release.sh check     can this commit be published? Uploads nothing
#   ./scripts/release.sh publish   uploads both crates to crates.io
#
# .github/workflows/release.yml runs both. `check` also runs by hand; for a tag it needs in the
# environment GITHUB_REF (refs/tags/v2.0.0), and the history of main.
set -eo pipefail
cd "$(dirname "$0")/.."
crates=(contextdb contextdb-cli) # the shell needs the library, so the library goes first

version_of() {
  cargo metadata --no-deps --locked --format-version 1 | jq -r --arg name "$1" '.packages[] | select(.name == $name) | .version'
}

check() {
  failed=0
  version=$(version_of contextdb)
  shell=$(version_of contextdb-cli)
  if test "$version" != "$shell"; then
    printf 'error: contextdb is version %s and contextdb-cli is %s\nhelp: give both the same version\n' "$version" "$shell"
    failed=1
  fi
  if [[ "$GITHUB_REF" == refs/tags/* ]]; then
    if test "$GITHUB_REF" != "refs/tags/v$version"; then
      printf 'error: the tag is %s and the crates are version %s\nhelp: tag the commit whose crates have the version of the tag\n' "${GITHUB_REF#refs/tags/}" "$version"
      failed=1
    fi
    if ! git merge-base --is-ancestor HEAD origin/main; then
      printf 'error: the tagged commit is not in main\nhelp: merge it into main, and tag it there\n'
      failed=1
    fi
  fi
  # crates.io drops the git address of a dependency, so a user would get other code than the tests ran.
  if git_packages=$(grep -B2 '^source = "git+' Cargo.lock | sed -n 's/^name = "\(.*\)"/\1/p') && test -n "$git_packages"; then
    printf 'error: taken from git and not from crates.io: %s\nhelp: publish it on crates.io, and name that version, with no git address, in Cargo.toml\n' "$git_packages"
    failed=1
  fi
  if grep -rn --include='*.md' 'not on crates.io yet' README.md crates docs skills; then
    printf 'error: a page says that contextdb is not on crates.io yet\nhelp: write there how to add it from crates.io, and have cargo release keep that version up to date (pre-release-replacements in Cargo.toml)\n'
    failed=1
  fi
  test "$failed" -eq 0
  # Packs both crates and builds them from the packages, as a user would get them.
  cargo publish --workspace --dry-run --locked
}

publish() {
  for crate in "${crates[@]}"; do
    version=$(version_of "$crate")
    # A run started again after one upload failed goes on with what is missing.
    if curl --silent --fail "https://index.crates.io/${crate:0:2}/${crate:2:2}/$crate" | jq -e --arg version "$version" 'select(.vers == $version)' > /dev/null; then
      echo "$crate $version is on crates.io already"
    else
      cargo publish -p "$crate" --locked
    fi
  done
}

case "$1" in
  check|publish) "$1" ;;
  *) sed -n '2,/^set /p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2 ;;
esac
