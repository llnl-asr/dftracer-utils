#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Open, update or close the develop issue for the Packages run $GITHUB_RUN_ID. $GREEN is its result.
# $FULL is false for a short night, which cannot show that a full run is green again.
# $UPLOAD is true when this run publishes $VERSION.
set -euo pipefail

title="Full CI fails on develop"
url="$GITHUB_SERVER_URL/$GH_REPO/actions/runs/$GITHUB_RUN_ID"
short=$([[ "$FULL" == false ]] && echo true || echo false)
newer=$(gh api "repos/$GH_REPO/actions/workflows/python-publish.yaml/runs?branch=develop&per_page=20" \
  --jq ".workflow_runs[] | select(.event != \"release\" and .id > $GITHUB_RUN_ID and
    ($short or (.display_title | endswith(\"(short)\") | not))) | .id")
for run in $newer; do
  # A night that found nothing to do, or that waits for this one, skips this job.
  worked=$(gh api "repos/$GH_REPO/actions/runs/$run/jobs?per_page=100" \
    --jq 'any(.jobs[]; .name == "Web UI" and .conclusion != "skipped")')
  if [[ "$worked" == true ]]; then
    echo "The newer run $run reports."
    exit
  fi
done
issue=$(gh issue list --state open --limit 200 --json number,title \
  --jq "[.[] | select(.title == \"$title\")][0].number // empty")

if [[ "$GREEN" == true ]]; then
  if [[ -z "$issue" || "$short" == true ]]; then exit; fi
  if [[ "$UPLOAD" != true ]]; then
    # An earlier run may have uploaded only a part of the files.
    state=$(python3 scripts/ci/packaging.py published dftracer-utils "$VERSION" || echo unknown)
    if [[ "$state" != absent && "$state" != complete ]]; then
      echo "PyPI lacks files of $VERSION ($state), so the issue stays open."
      exit
    fi
  fi
  gh issue close "$issue" --comment "Green at $GITHUB_SHA: $url"
  exit
fi
scripts/ci/sweep_record.sh || echo "No record of the last sweep"
verdict=$(python3 scripts/ci/sweep.py verdict "$GITHUB_RUN_ID" || echo unknown)
echo "$verdict"
if [[ "$verdict" == restart* ]]; then
  echo "The bot restarts this run, so it is too early for a report."
  exit
fi

green=$(python3 scripts/ci/plan_packages.py last-proven || true)
{
  echo "Commit $GITHUB_SHA: $url"
  echo "Verdict: $verdict"
  echo
  gh api --paginate "repos/$GH_REPO/actions/runs/$GITHUB_RUN_ID/jobs?per_page=100" \
    --jq '.jobs[] | select(.conclusion == "failure" or .conclusion == "cancelled") | "- [\(.name)](\(.html_url)): \(.conclusion)"'
  echo
  echo "Last green commit: ${green:-none}"
  if [[ -n "$green" ]]; then
    echo "Merged since then:"
    git log --first-parent --max-count=40 --format='- %h %s' "$green..HEAD"
  fi
} > body.md
if [[ -n "$issue" ]]; then
  gh issue comment "$issue" --body-file body.md
else
  gh issue create --title "$title" --body-file body.md
fi
