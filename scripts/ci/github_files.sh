#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# github_files.sh linux|all
# Put dist/ and package/ on the GitHub release $TAG. A night makes that pre-release, and with
# `all` also moves develop-latest. Safe to run again.
set -euo pipefail

lane=$1
pending='> The macOS files are still on their way, here and on PyPI.'
about="PyPI: dftracer-utils $VERSION with dftracer-utils-native $NATIVE_VERSION. Verify a file: gh attestation verify <file> --repo $GH_REPO"
(cd package && sha256sum -- *.tar.gz > SHA256SUMS)

files=(package/*)
if [[ "$GITHUB_EVENT_NAME" != release ]]; then
  files+=(dist/*)
  if ! gh release view "$TAG" >/dev/null 2>&1; then
    gh release create "$TAG" --target "$GITHUB_SHA" --prerelease --title "$VERSION (${GITHUB_SHA::8})" \
      --notes "Built from $GITHUB_SHA on develop. $about"
  fi
fi
gh release upload "$TAG" "${files[@]}" --clobber

body=$(gh release view "$TAG" --json body --jq .body)
rest=${body#"$pending"}
if [[ "$lane" == linux ]]; then
  gh release edit "$TAG" --notes "$pending"$'\n\n'"$rest"
  exit
fi
gh release edit "$TAG" --notes "$(sed '/./,$!d' <<<"$rest")"
if [[ "$GITHUB_EVENT_NAME" == release ]]; then exit; fi

# The macOS files of an older night can come after a newer night.
latest=$(git rev-parse --quiet --verify 'refs/tags/develop-latest^{commit}' || true)
if [[ -z "$latest" ]] || git merge-base --is-ancestor "$latest" HEAD; then
  gh release delete develop-latest --cleanup-tag --yes || true
  gh release create develop-latest "${files[@]}" --target "$GITHUB_SHA" --prerelease \
    --title "develop-latest: $VERSION (${GITHUB_SHA::8})" \
    --notes "Latest build of develop, from $GITHUB_SHA. $about"
fi

# Keep the ten newest nightlies.
gh release list --limit 200 --json tagName,isPrerelease,createdAt \
  --jq '[.[] | select(.isPrerelease and (.tagName | test("^(nightly|pre)-")))] | sort_by(.createdAt) | reverse | .[10:] | .[].tagName' |
  while read -r old; do gh release delete "$old" --cleanup-tag --yes; done
