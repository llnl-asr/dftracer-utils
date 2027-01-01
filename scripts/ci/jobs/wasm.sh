#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# wasm.sh <install|build|run>
source "$(dirname "$0")/common.sh"

emsdk="${RUNNER_TEMP:-/tmp}/emsdk"

install() {
  apt_install ninja-build
  scripts/ci/install_emsdk.sh "$emsdk"
}

# It reads variables that may be unset.
use_emsdk() {
  set +u
  # shellcheck disable=SC1091
  source "$emsdk/emsdk_env.sh"
  set -u
}

build() {
  use_emsdk
  cmake --preset wasm-tests
  cmake --build --preset wasm-tests
}

run() {
  ctest --preset wasm-tests
}

run_step "${1:-}" install build run
