#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Build the C and C++ install layout (bin, lib, include, CMake package files)
# with Release dependencies and pack it.
#
#   package.sh <deps directory> <output tarball> [wasm]
#
# The deps directory holds the dependency installs the wheels use, so the
# build links the same libraries as the wheels. The wasm package
# has static libraries only and needs emsdk_env.sh. With it comes the package
# of js/ for npm, next to the tarball and with -js in place of -wasm.

set -euo pipefail

deps="$(cd "${1:?deps directory}" && pwd)"
out="$(mkdir -p "$(dirname "${2:?output tarball}")" && cd "$(dirname "$2")" && pwd)/$(basename "$2")"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
kind="${3:-native}"
preset=release variants="shared;static"
if [ "$kind" = wasm ]; then preset=wasm variants=static; fi
build="${root}/build/package-${preset}"
prefix="${build}/prefix"

export DFTRACER_UTILS_DEPS_PREFIX="${deps}"

launcher=()
if command -v sccache >/dev/null 2>&1; then
	launcher=(-DCMAKE_C_COMPILER_LAUNCHER=sccache -DCMAKE_CXX_COMPILER_LAUNCHER=sccache
		-DCMAKE_ASM_COMPILER_LAUNCHER=sccache)
fi

rm -rf "${prefix}"
cmake --preset "${preset}" -B "${build}" \
	-DDFTRACER_UTILS_LOCAL_PACKAGES=OFF \
	-DDFTRACER_UTILS_DEPS_BUILD_TYPE=Release \
	-DDFTRACER_UTILS_TESTS=OFF \
	-DCMAKE_INSTALL_PREFIX="${prefix}" \
	-DCMAKE_INSTALL_LIBDIR=lib \
	${launcher[@]+"${launcher[@]}"}
cmake --build "${build}"
cmake --install "${build}"
tar -czf "${out}" -C "${prefix}" .
"${root}/scripts/ci/check_package.sh" "${out}" "${variants}" "$kind"
echo "packed ${out} ($(du -h "${out}" | cut -f1))"

if [ "$kind" = wasm ]; then
	cmake --build "${build}" --target dftracer_utils_js
	stage="${build}/js-package"
	rm -rf "${stage}"
	mkdir -p "${stage}"
	npm --prefix "${root}/js" ci
	npm --prefix "${root}/js" run build -- --outDir "${stage}/dist"
	cp "${build}"/js/engine.{js,wasm} "${stage}/dist/"
	cp "${root}"/js/{package.json,README.md} "${root}"/{LICENSE,NOTICE,THIRD-PARTY-NOTICES.md} "${stage}/"
	cd "${stage}"
	# npm wants 1.2.3-dev.4 for 1.2.3.dev4.
	npm pkg set version="$(bash "${root}/scripts/ci/version.sh" | sed -E 's/\.dev/-dev./')"
	npm pkg delete scripts devDependencies engines
	js="${out%-wasm.tar.gz}-js.tar.gz"
	mv "$(npm pack --silent)" "${js}"
	echo "packed ${js} ($(du -h "${js}" | cut -f1))"
fi
