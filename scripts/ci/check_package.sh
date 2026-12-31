#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Unpack a package from package.sh and build a project outside this tree
# against it.
#
#   check_package.sh <tarball> <variants, such as "shared;static"> [wasm]
#
# CC and CXX name the compilers. Node runs the programs of a wasm package.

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
if [ "${3:-native}" = wasm ]; then
	wasm="-pthread -m64"
	flags=(-DTOOLCHAIN_FILE="${EMSDK:?source emsdk_env.sh first}/upstream/emscripten/cmake/Modules/Platform/Emscripten.cmake"
		-DRUNNER="${EMSDK_NODE}" -DSUFFIX=.js -DC_FLAGS="${wasm}" -DCXX_FLAGS="${wasm}"
		-DLINKER_FLAGS="-sNODERAWFS=1 -sPROXY_TO_PTHREAD=1 -sEXIT_RUNTIME=1 -sALLOW_MEMORY_GROWTH=1 -sMAXIMUM_MEMORY=4GB")
elif [ "$(uname -s)" = Linux ]; then
	flags=(-DCXX_FLAGS=-fPIE -DLINKER_FLAGS=-pie)
fi

cmake -DSOURCE_DIR="${root}/tests/package_consumer" -DWORK_DIR="${work}/build" \
	-DPREFIX="${work}/package" -DVARIANTS="${variants}" \
	-DGENERATOR="Unix Makefiles" \
	-DC_COMPILER="${CC:-cc}" -DCXX_COMPILER="${CXX:-c++}" \
	${flags[@]+"${flags[@]}"} -P "${root}/tests/package_consumer/run.cmake"

if [ "${3:-native}" = wasm ]; then
	PKG_CONFIG_LIBDIR="$(find "${work}/package" -name pkgconfig)"
	export PKG_CONFIG_LIBDIR PKG_CONFIG_PATH=
	em++ -std=c++20 $(pkg-config --cflags dftracer_utils_duql) \
		-c "${root}/tests/package_consumer/filter_consumer.cpp" -o "${work}/consumer.o"
	em++ "${work}/consumer.o" $(pkg-config --static --libs dftracer_utils_duql) \
		-sNODERAWFS=1 -sEXIT_RUNTIME=1 -o "${work}/consumer.js"
	"${EMSDK_NODE}" "${work}/consumer.js"
fi
