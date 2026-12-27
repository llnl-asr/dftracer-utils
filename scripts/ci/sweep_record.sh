#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Write sweep-record.json of the last sweep, when there is one. An API error is an error here,
# because a sweep that starts empty would forget the runs it stopped.
set -euo pipefail

# A pull request can carry a sweep.yml of its own, so its runs do not count.
runs=$(gh api "repos/$GH_REPO/actions/workflows/sweep.yml/runs?branch=develop&status=completed&per_page=50" \
  --jq '.workflow_runs[] | select(.event == "schedule" or .event == "workflow_run" or .event == "workflow_dispatch") | select(.conclusion != "skipped") | .id')
for run in $runs; do
  found=$(gh api "repos/$GH_REPO/actions/runs/$run/artifacts?name=sweep-record" --jq '[.artifacts[] | select(.expired | not)] | length')
  if [[ "$found" != 0 ]]; then
    gh run download "$run" --name sweep-record --dir .
    echo "Record of sweep $run"
    exit
  fi
done
echo "No record yet"
