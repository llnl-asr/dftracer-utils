#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Unpack a package from package.sh and build a project outside this tree
# against it.
#
#   check_package.sh <tarball> <variants, such as "shared;static">
#
# CC and CXX name the compilers.

set -euo pipefail

tarball="${1:?tarball}"
variants="${2:?variants}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

mkdir "${work}/package"
tar -xzf "${tarball}" -C "${work}/package"

# Debian and Ubuntu link position-independent programs, the build image does not.
flags=()
if [ "$(uname -s)" = Linux ]; then
	flags=(-DCXX_FLAGS=-fPIE -DLINKER_FLAGS=-pie)
fi

cmake -DSOURCE_DIR="${root}/tests/package_consumer" -DWORK_DIR="${work}/build" \
	-DPREFIX="${work}/package" -DVARIANTS="${variants}" \
	-DGENERATOR="Unix Makefiles" \
	-DC_COMPILER="${CC:-cc}" -DCXX_COMPILER="${CXX:-c++}" \
	${flags[@]+"${flags[@]}"} -P "${root}/tests/package_consumer/run.cmake"
