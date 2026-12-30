#!/usr/bin/env bash
# GitHub ends a job that waited 15 minutes for a machine and got none, which macOS jobs sometimes
# do. The run is then red with nothing wrong in the code. This starts such jobs again, and
# leaves a run alone in which any job failed for a reason of its own.
#
#   ./scripts/rerun-without-machine.sh <run id>
#
# .github/workflows/rerun.yml runs it. It needs gh and jq, and in the environment
# GITHUB_REPOSITORY and a GH_TOKEN that may start jobs.
set -eo pipefail
run=${1:?name a run}
jobs=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run/jobs?per_page=100" --jq '.jobs[] | select(.conclusion != "success" and .conclusion != "skipped") | "\(.id) \(.name)"')
test -n "$jobs" || { echo "no job of run $run failed"; exit 0; }
while read -r id name; do
  if ! gh api "repos/$GITHUB_REPOSITORY/check-runs/$id/annotations" --jq '.[].message' | grep -q 'not acquired by Runner'; then
    echo "left alone: $name ended for a reason of its own"
    exit 0
  fi
  echo "got no machine: $name"
done <<< "$jobs"
gh run rerun "$run" --repo "$GITHUB_REPOSITORY" --failed
