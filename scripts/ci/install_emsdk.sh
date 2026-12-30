#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Install the pinned Emscripten: install_emsdk.sh <new folder>, then source its emsdk_env.sh.
set -euo pipefail
commit=edd18ad591c79d6dd4ab74a718caca49d21d8fa2
version=7.0.5
git init -q "${1:?folder}"
cd "$1"
git fetch -q --depth 1 https://github.com/emscripten-core/emsdk "$commit"
git checkout -q FETCH_HEAD
./emsdk install "$version"
./emsdk activate "$version"
# sccache hashes em++, which is a script, and not the Clang behind it.
if [[ -n "${GITHUB_ENV:-}" ]]; then echo "SCCACHE_C_CUSTOM_CACHE_BUSTER=emsdk-$version" >>"$GITHUB_ENV"; fi
