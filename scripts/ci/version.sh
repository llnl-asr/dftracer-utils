#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Print the version of HEAD: X.Y.Z on a release tag, else <next patch>.dev<UTC commit time>.
# `version.sh native` prints the version of the native package to build or pin, the same one by default.
# `version.sh native-commit` prints the newest commit that changed a file of the native package.
# RELEASE_VERSION and RELEASE_NATIVE_VERSION win, so a tag pushed during a run changes nothing.
set -euo pipefail

if [[ "${1:-}" == native-commit ]]; then
  cd "$(git rev-parse --show-toplevel)"
  git log --first-parent -1 --format=%H -- \
    CMakeLists.txt LICENSE NOTICE THIRD-PARTY-NOTICES.md VERSION cmake include pyproject.toml src web \
    .github/actions/wheel-build .github/workflows/{wheel.yml,python-publish.yaml} scripts/ci/{deps_cache,install_sccache,version}.sh scripts/ci/jobs/{common,wheel}.sh scripts/ci/{packaging.py,visual_studio.ps1} \
    ':!src/dftracer/utils/python'
  exit
fi

fixed=${RELEASE_VERSION:-}
if [[ "${1:-}" == native ]]; then fixed=${RELEASE_NATIVE_VERSION:-}; fi
if [[ -n "$fixed" ]]; then
  echo "$fixed"
  exit
fi

tag=$(git describe --tags --abbrev=0 --match 'v[0-9]*')
if [[ ! "$tag" =~ ^v([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
  echo "version.sh: tag $tag is not vX.Y.Z" >&2
  exit 1
fi
if git describe --tags --exact-match --match "$tag" HEAD >/dev/null 2>&1; then
  echo "${tag#v}"
else
  time=$(TZ=UTC git log -1 --format=%cd --date=format-local:%y%m%d%H%M%S HEAD)
  echo "${BASH_REMATCH[1]}.${BASH_REMATCH[2]}.$((10#${BASH_REMATCH[3]} + 1)).dev$time"
fi
